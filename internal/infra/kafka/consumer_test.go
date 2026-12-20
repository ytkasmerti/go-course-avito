package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"
)

const testTopic = "trip.commands.v1"

// Подмена клиента брокера, выдает заготовленные записи, запоминает коммиты
type fakeClient struct {
	mu       sync.Mutex
	polls    []kgo.Fetches
	blocked  bool
	released chan struct{}
	commits  []int64
	closed   chan struct{}
}

func newFakeClient(polls ...kgo.Fetches) *fakeClient {
	return &fakeClient{polls: polls, closed: make(chan struct{})}
}

func (f *fakeClient) PollRecords(ctx context.Context, _ int) kgo.Fetches {
	f.mu.Lock()
	if len(f.polls) > 0 {
		fetches := f.polls[0]
		f.polls = f.polls[1:]
		f.blocked, f.released = true, make(chan struct{})
		f.mu.Unlock()
		return fetches
	}
	f.mu.Unlock()
	<-ctx.Done()
	return nil
}

func (f *fakeClient) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range rs {
		f.commits = append(f.commits, r.Offset)
	}
	return nil
}

func (f *fakeClient) AllowRebalance() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.blocked {
		f.blocked = false
		close(f.released)
	}
}

// Как BlockRebalanceOnPoll, пока ребаланс заблокирован, выход из группы ждет
func (f *fakeClient) Close() {
	f.mu.Lock()
	blocked, released := f.blocked, f.released
	f.mu.Unlock()
	if blocked {
		<-released
	}
	close(f.closed)
}

func (f *fakeClient) committed() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.commits...)
}

type fakeLag struct {
	total int64
	err   error
}

func (f *fakeLag) TotalLag(context.Context) (int64, error) { return f.total, f.err }

func rec(offset int64) *kgo.Record {
	return &kgo.Record{Topic: testTopic, Partition: 0, Offset: offset}
}

func fetchOf(recs ...*kgo.Record) kgo.Fetches {
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{
		Topic:      testTopic,
		Partitions: []kgo.FetchPartition{{Partition: 0, Records: recs}},
	}}}}
}

func newTestConsumer(t *testing.T, cl client, lag lagReader, mp metric.MeterProvider) *Consumer {
	t.Helper()
	c, err := newConsumer(cl, lag, testTopic, slog.New(slog.NewJSONHandler(io.Discard, nil)), mp)
	require.NoError(t, err)
	return c
}

// Проверяет остановку с зависшим обработчиком,  Shutdown укладывается в бюджет,
// ребаланс освобождается до закрытия клиента, иначе Close ждал бы воркеров бесконечно
func TestConsumer_ShutdownWithHungHandler(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	cl := newFakeClient(fetchOf(rec(5)))
	c := newTestConsumer(t, cl, &fakeLag{}, noop.NewMeterProvider())
	started, release := make(chan struct{}), make(chan struct{})
	c.Start(context.Background(), func(context.Context, Message) error {
		close(started)
		<-release // обработчик завис
		return nil
	})
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, c.Shutdown(ctx), context.DeadlineExceeded)

	select {
	case <-cl.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("клиент не закрылся: ребаланс не освобожден")
	}
	close(release)
	<-c.done
}

// Проверяет штатную остановку, текущее сообщение дорабатывается и коммитится, остальные из выдачи остаются до рестарта
func TestConsumer_ShutdownFinishesCurrentMessage(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	cl := newFakeClient(fetchOf(rec(5), rec(6)))
	c := newTestConsumer(t, cl, &fakeLag{}, noop.NewMeterProvider())
	started, proceed := make(chan struct{}), make(chan struct{})
	var handled []int64 // пишет только обработчик, читаем после остановки
	c.Start(context.Background(), func(_ context.Context, m Message) error {
		handled = append(handled, m.Offset)
		if m.Offset == 5 {
			close(started)
			<-proceed
		}
		return nil
	})
	<-started
	c.cancel() // чтение остановлено, первое сообщение еще в работе
	close(proceed)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, c.Shutdown(ctx))
	require.Equal(t, []int64{5}, handled)
	require.Equal(t, []int64{5}, cl.committed())
	<-cl.closed
}

func lagPoints(t *testing.T, reader *sdkmetric.ManualReader) []int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var res []int64
	for _, sm := range rm.ScopeMetrics {
		for _, metr := range sm.Metrics {
			if metr.Name != "tripgo.consumer.lag" {
				continue
			}
			g, ok := metr.Data.(metricdata.Gauge[int64])
			require.True(t, ok)
			for _, dp := range g.DataPoints {
				res = append(res, dp.Value)
			}
		}
	}
	return res
}

// Проверяет tripgo.consumer.lag: значение берется у брокера, при его недоступности точка не отдается
func TestConsumer_LagGauge(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	lag := &fakeLag{total: 7}
	newTestConsumer(t, newFakeClient(), lag, mp)

	require.Equal(t, []int64{7}, lagPoints(t, reader)) // виден до чтения первой команды
	lag.err = errors.New("broker down")
	require.Empty(t, lagPoints(t, reader))
}

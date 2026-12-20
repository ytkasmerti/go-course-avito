package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Запись топика без привязки к клиенту брокера
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   map[string]string
}

// Возвращает nil, когда сообщение можно коммитить - обработано либо отправлено в DLQ
// Ошибка значит, что не удалось даже отправить в DLQ, сообщение не коммитится и обрабатывается заново
type HandlerFunc func(ctx context.Context, m Message) error

const (
	maxPollRecords        = 100
	maxParallelPartitions = 8 // ограничение параллелизма, не больше восьми сразу
	retryPause            = time.Second
	commitTimeout         = 5 * time.Second
	lagTimeout            = 3 * time.Second
)

// Клиент брокера, позволяет проверять остановку без брокера
type client interface {
	PollRecords(ctx context.Context, maxPollRecords int) kgo.Fetches
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	AllowRebalance()
	Close()
}

// Лаг группы по данным брокера
type lagReader interface {
	TotalLag(ctx context.Context) (int64, error)
}

// Лаг как разница между концом топика и закоммиченными offset группы, считает брокер
type brokerLag struct {
	adm   *kadm.Client
	group string
}

func (l brokerLag) TotalLag(ctx context.Context) (int64, error) {
	lags, err := l.adm.Lag(ctx, l.group)
	if err != nil {
		return 0, fmt.Errorf("fetch group lag: %w", err)
	}
	described, ok := lags[l.group]
	if !ok {
		return 0, fmt.Errorf("group %s not found", l.group)
	}
	if err := described.Error(); err != nil {
		return 0, fmt.Errorf("calculate group lag: %w", err)
	}
	return described.Lag.Total(), nil
}

type Consumer struct {
	cl     client
	lag    lagReader
	log    *slog.Logger
	topic  string
	tracer trace.Tracer
	cancel context.CancelFunc
	done   chan struct{}
}

func NewConsumer(brokers []string, group, topic string, log *slog.Logger) (*Consumer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), // новая группа читает с начала, команды до первого старта не теряются
		kgo.DisableAutoCommit(),                           // оффсет коммитим сами и только после обработки
		kgo.BlockRebalanceOnPoll(),                        // ребаланс не начнется, пока партиции обрабатываются и коммитятся
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}
	c, err := newConsumer(cl, brokerLag{adm: kadm.NewClient(cl), group: group}, topic, log, otel.GetMeterProvider())
	if err != nil {
		cl.Close()
		return nil, err
	}
	return c, nil
}

func newConsumer(cl client, lag lagReader, topic string, log *slog.Logger, mp metric.MeterProvider) (*Consumer, error) {
	c := &Consumer{
		cl:     cl,
		lag:    lag,
		log:    log,
		topic:  topic,
		tracer: otel.Tracer("trip-service/kafka"),
		done:   make(chan struct{}),
	}
	_, err := mp.Meter("trip-service/kafka").Int64ObservableGauge("tripgo.consumer.lag",
		metric.WithDescription("Group lag: topic end offsets minus committed offsets"),
		metric.WithInt64Callback(c.observeLag))
	if err != nil {
		return nil, fmt.Errorf("init consumer lag metric: %w", err)
	}
	return c, nil
}

// Лаг берется у брокера, поэтому уменьшается только после коммита и виден даже до чтения первой команды
// Если брокер не ответил, значение не отдаем, чтобы не показывать устаревшее
func (c *Consumer) observeLag(ctx context.Context, o metric.Int64Observer) error {
	ctx, cancel := context.WithTimeout(ctx, lagTimeout)
	defer cancel()
	total, err := c.lag.TotalLag(ctx)
	if err != nil {
		c.log.WarnContext(ctx, "consumer lag unavailable", slog.Any("err", err))
		return nil
	}
	o.Observe(total)
	return nil
}

// Запускает цикл чтения в фоне, останавливается по Shutdown
func (c *Consumer) Start(ctx context.Context, handle HandlerFunc) {
	ctx, c.cancel = context.WithCancel(ctx)
	go func() {
		defer close(c.done)
		c.log.InfoContext(ctx, "commands consumer started", slog.String("topic", c.topic))
		c.run(ctx, handle)
		c.log.InfoContext(ctx, "commands consumer stopped")
	}()
}

// Дорабатывает текущие сообщения и выходит из группы, по истечении ctx не ждет
func (c *Consumer) Shutdown(ctx context.Context) error {
	c.cancel()
	var err error
	select {
	case <-c.done:
	case <-ctx.Done():
		err = fmt.Errorf("stop commands consumer: %w", ctx.Err())
	}
	// Ребаланс разблокируем до закрытия, пока воркеры заняты, Close ждал бы AllowRebalance и держал остановку
	c.cl.AllowRebalance()
	closed := make(chan struct{})
	go func() {
		c.cl.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-ctx.Done():
		if err == nil {
			err = fmt.Errorf("close commands consumer: %w", ctx.Err())
		}
	}
	return err
}

func (c *Consumer) run(ctx context.Context, handle HandlerFunc) {
	sem := make(chan struct{}, maxParallelPartitions)
	for ctx.Err() == nil {
		fetches := c.cl.PollRecords(ctx, maxPollRecords)
		if fetches.IsClientClosed() {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if ctx.Err() == nil {
				c.log.WarnContext(ctx, "consumer fetch failed", slog.String("topic", topic),
					slog.Int("partition", int(partition)), slog.Any("err", err))
			}
		})
		// партиции обрабатываются независимо, внутри партиции по порядку
		var wg sync.WaitGroup
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) == 0 {
				return
			}
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer func() {
					<-sem
					wg.Done()
				}()
				c.processPartition(ctx, p, handle)
			}()
		})
		wg.Wait()
		c.cl.AllowRebalance()
	}
}

func (c *Consumer) processPartition(ctx context.Context, p kgo.FetchTopicPartition, handle HandlerFunc) {
	var last *kgo.Record
	for _, rec := range p.Records {
		// при остановке текущее сообщение дорабатываем, остальные придут после рестарта
		if ctx.Err() != nil || !c.process(ctx, rec, handle) {
			break
		}
		last = rec
	}
	if last == nil {
		return
	}
	// коммит после обработки: при падении между обработкой и коммитом сообщение придет повторно, дубль отсечет inbox
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	if err := c.cl.CommitRecords(ctx, last); err != nil {
		c.log.ErrorContext(ctx, "commit offsets failed", slog.String("topic", last.Topic),
			slog.Int("partition", int(last.Partition)), slog.Int64("offset", last.Offset), slog.Any("err", err))
	}
}

// Повторяет только случай, когда обработчик не смог отправить сообщение в DLQ, иначе было бы потеряно
// false значит, что сообщение не обработано из-за остановки
func (c *Consumer) process(ctx context.Context, rec *kgo.Record, handle HandlerFunc) bool {
	for {
		err := c.handleOnce(ctx, rec, handle)
		if err == nil {
			return true
		}
		c.log.ErrorContext(ctx, "message handling failed, will retry", slog.String("topic", rec.Topic),
			slog.Int("partition", int(rec.Partition)), slog.Int64("offset", rec.Offset), slog.Any("err", err))
		select {
		case <-ctx.Done():
			return false
		case <-time.After(retryPause):
		}
	}
}

func (c *Consumer) handleOnce(ctx context.Context, rec *kgo.Record, handle HandlerFunc) error {
	msg := toMessage(rec)
	// контекст из заголовков, обработка продолжает трейс продюсера, а не начинает новый
	// сообщение дорабатываем даже при остановке, контекст без отмены
	ctx = otel.GetTextMapPropagator().Extract(context.WithoutCancel(ctx), propagation.MapCarrier(msg.Headers))
	ctx, span := c.tracer.Start(ctx, rec.Topic+" process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", rec.Topic),
			attribute.Int("messaging.destination.partition.id", int(rec.Partition)),
			attribute.Int64("messaging.kafka.offset", rec.Offset),
			attribute.String("messaging.operation.type", "process"),
		))
	defer span.End()
	err := handle(ctx, msg)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "handle failed")
	}
	return err
}

func toMessage(rec *kgo.Record) Message {
	headers := make(map[string]string, len(rec.Headers))
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	return Message{
		Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset,
		Key: rec.Key, Value: rec.Value, Headers: headers,
	}
}

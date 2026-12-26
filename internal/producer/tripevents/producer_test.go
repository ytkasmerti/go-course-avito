package tripevents_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	"github.com/ytkasmerti/go-course-avito/internal/model"
	"github.com/ytkasmerti/go-course-avito/internal/producer/tripevents"
)

const topic = "trip.events.v1"

type fixture struct {
	p      *tripevents.Producer
	pub    *Mockpublisher
	reader *sdkmetric.ManualReader
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	pub := NewMockpublisher(gomock.NewController(t))
	p, err := tripevents.New(pub, topic)
	require.NoError(t, err)
	return &fixture{p: p, pub: pub, reader: reader}
}

func (f *fixture) published(t *testing.T, result string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, f.reader.Collect(context.Background(), &rm))
	var sum int64
	for _, sm := range rm.ScopeMetrics {
		for _, metr := range sm.Metrics {
			if metr.Name != "tripgo.events.published" {
				continue
			}
			data, ok := metr.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range data.DataPoints {
				et, _ := dp.Attributes.Value("event_type")
				if r, _ := dp.Attributes.Value("result"); r.AsString() == result {
					require.Equal(t, "trip.completed", et.AsString())
					sum += dp.Value
				}
			}
		}
	}
	return sum
}

func finishedTrip() *model.Trip {
	started := time.Date(2026, 8, 24, 12, 0, 0, 123456000, time.UTC)
	finished := time.Date(2026, 8, 24, 12, 18, 0, 0, time.UTC)
	return &model.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		Price: 1450, Status: "completed", StartedAt: started, FinishedAt: &finished,
	}
}

// Проверяет ключ, заголовки и тело события по контракту
func TestProducer_PublishTripCompleted(t *testing.T) {
	f := newFixture(t)
	trip := finishedTrip()
	before := time.Now().Add(-time.Second)
	f.pub.EXPECT().Publish(gomock.Any(), topic, []byte(trip.ID.String()), gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, _ string, _, value []byte, headers map[string]string) error {
			require.Equal(t, "trip.completed", headers["event_type"])
			require.Equal(t, "application/json", headers["content-type"])

			var body map[string]any
			require.NoError(t, json.Unmarshal(value, &body))
			// event_id в заголовке и в теле один и тот же
			require.Equal(t, headers["event_id"], body["event_id"])
			_, err := uuid.Parse(headers["event_id"])
			require.NoError(t, err)
			require.Equal(t, "trip.completed", body["event_type"])
			require.Equal(t, trip.ID.String(), body["trip_id"])
			require.Equal(t, trip.UserID.String(), body["user_id"])
			require.Equal(t, trip.DriverID.String(), body["driver_id"])
			require.EqualValues(t, 1450, body["price"])
			require.Equal(t, "2026-08-24T12:00:00Z", body["started_at"]) // доли секунды отрезаны
			require.Equal(t, "2026-08-24T12:18:00Z", body["finished_at"])
			occurred, err := time.Parse(time.RFC3339, body["occurred_at"].(string))
			require.NoError(t, err)
			require.False(t, occurred.Before(before.Truncate(time.Second)))
			return nil
		})

	require.NoError(t, f.p.PublishTripCompleted(context.Background(), trip))
	require.EqualValues(t, 1, f.published(t, "ok"))
	require.EqualValues(t, 0, f.published(t, "error"))
}

// Проверяет ошибку публикации, она возвращается вызывающему и считается как потерянное событие
func TestProducer_PublishTripCompleted_Error(t *testing.T) {
	f := newFixture(t)
	boom := errors.New("broker down")
	f.pub.EXPECT().Publish(gomock.Any(), topic, gomock.Any(), gomock.Any(), gomock.Any()).Return(boom)

	err := f.p.PublishTripCompleted(context.Background(), finishedTrip())
	require.ErrorIs(t, err, boom)
	require.EqualValues(t, 1, f.published(t, "error"))
	require.EqualValues(t, 0, f.published(t, "ok"))
}

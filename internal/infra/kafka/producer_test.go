package kafka_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/ytkasmerti/go-course-avito/internal/infra/kafka"
)

// Проверяет, что недоступный брокер не подвешивает Publish, ошибка приходит в пределах таймаута, длительность и спан записаны
func TestProducer_Publish_BrokerDown(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))

	p, err := kafka.NewProducer([]string{"127.0.0.1:1"}, time.Second)
	require.NoError(t, err)
	t.Cleanup(p.Close)

	start := time.Now()
	err = p.Publish(context.Background(), "trip.events.v1", []byte("k"), []byte("v"),
		map[string]string{"event_type": "trip.completed"})
	require.Error(t, err)
	require.Less(t, time.Since(start), 5*time.Second)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var count uint64
	for _, sm := range rm.ScopeMetrics {
		for _, metr := range sm.Metrics {
			if metr.Name != "messaging.publish.duration" {
				continue
			}
			h, ok := metr.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			for _, dp := range h.DataPoints {
				dest, _ := dp.Attributes.Value("messaging.destination.name")
				require.Equal(t, "trip.events.v1", dest.AsString())
				count += dp.Count
			}
		}
	}
	require.EqualValues(t, 1, count)

	spans := rec.Ended()
	require.Len(t, spans, 1)
	require.Equal(t, trace.SpanKindProducer, spans[0].SpanKind())
	require.Equal(t, otelcodes.Error, spans[0].Status().Code)
}

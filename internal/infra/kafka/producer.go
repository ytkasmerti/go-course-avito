package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Синхронный producer, Publish возвращает результат доставки, чтобы вызывающий мог посчитать потерю события
type Producer struct {
	cl       *kgo.Client
	timeout  time.Duration
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

// Конструктор не соединяется с брокером, сервис стартует и при недоступном брокере
func NewProducer(brokers []string, timeout time.Duration) (*Producer, error) {
	duration, err := otel.Meter("trip-service/kafka").Float64Histogram("messaging.publish.duration",
		metric.WithUnit("s"), metric.WithDescription("Publish to topic duration"))
	if err != nil {
		return nil, fmt.Errorf("init publish metrics: %w", err)
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RecordDeliveryTimeout(timeout), // запись не зависает в буфере, если брокер недоступен
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	return &Producer{cl: cl, timeout: timeout, tracer: otel.Tracer("trip-service/kafka"), duration: duration}, nil
}

func (p *Producer) Publish(ctx context.Context, topic string, key, value []byte, headers map[string]string) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	ctx, span := p.tracer.Start(ctx, topic+" publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", topic),
			attribute.String("messaging.operation.type", "publish"),
		))
	defer span.End()

	// контекст трассировки уходит в заголовки сообщения - потребитель продолжит этот трейс
	carrier := propagation.MapCarrier{}
	for k, v := range headers {
		carrier[k] = v
	}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	rec := &kgo.Record{Topic: topic, Key: key, Value: value}
	for k, v := range carrier {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	start := time.Now()
	err := p.cl.ProduceSync(ctx, rec).FirstErr()
	p.duration.Record(ctx, time.Since(start).Seconds(),
		metric.WithAttributes(attribute.String("messaging.destination.name", topic)))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
		return fmt.Errorf("publish to %s: %w", topic, err)
	}
	return nil
}

// закрывает соединения с брокером при остановке сервиса
func (p *Producer) Close() { p.cl.Close() }

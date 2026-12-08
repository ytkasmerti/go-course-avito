package push

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/ytkasmerti/go-course-avito/internal/generated/push/v1"
	"github.com/ytkasmerti/go-course-avito/internal/infra/telemetry"
)

// Различаем отказ по контракту и временную недоступность
var (
	ErrRejected    = errors.New("push rejected")
	ErrUnavailable = errors.New("push unavailable")
)

type Client struct {
	conn    *grpc.ClientConn
	push    pushv1.PushServiceClient
	timeout time.Duration
}

// Соединение создается один раз и переиспользуется всеми вызовами
// NewClient не соединяется сразу, сервис стартует и при недоступном Push Service, соединение поднимется на первом вызове
func New(addr string, timeout time.Duration) (*Client, error) {
	duration, err := otel.Meter("trip-service/push").Float64Histogram("rpc.client.duration",
		metric.WithUnit("s"), metric.WithDescription("gRPC client call duration"))
	if err != nil {
		return nil, fmt.Errorf("init rpc client metrics: %w", err)
	}
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(observe(duration)),
	)
	if err != nil {
		return nil, fmt.Errorf("create push grpc client: %w", err)
	}
	return &Client{conn: conn, push: pushv1.NewPushServiceClient(conn), timeout: timeout}, nil
}

// Просит устройство водителя прислать координату, одна попытка
func (c *Client) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	_, err := c.push.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	if err != nil {
		return mapError(err)
	}
	return nil
}

// закрывает соединение при остановке сервиса
func (c *Client) Close() { _ = c.conn.Close() }

// UNAVAILABLE, DEADLINE_EXCEEDED и RESOURCE_EXHAUSTED это временная недоступность
// Код остается в тексте ошибки, по нему различаем причины в логах
func mapError(err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return fmt.Errorf("push transport: %w", err)
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
		return fmt.Errorf("%w: %s: %s", ErrUnavailable, st.Code(), st.Message())
	case codes.InvalidArgument:
		return fmt.Errorf("%w: %s: %s", ErrRejected, st.Code(), st.Message())
	default:
		return fmt.Errorf("push: %s: %s", st.Code(), st.Message())
	}
}

// Клиентский interceptor - спан вызова Push Service и метрика rpc.client.duration с кодом ответа
func observe(duration metric.Float64Histogram) grpc.UnaryClientInterceptor {
	tracer := otel.Tracer("trip-service/push")
	return func(ctx context.Context, fullMethod string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		service, method := telemetry.SplitRPCMethod(fullMethod)
		attrs := []attribute.KeyValue{
			attribute.String("rpc.system", "grpc"),
			attribute.String("rpc.service", service),
			attribute.String("rpc.method", method),
		}
		ctx, span := tracer.Start(ctx, fullMethod, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attrs...))
		defer span.End()

		// контекст клиентского спана уходит в метаданные: Push Service продолжает этот трейс
		md, ok := metadata.FromOutgoingContext(ctx)
		if ok {
			md = md.Copy()
		} else {
			md = metadata.MD{}
		}

		otel.GetTextMapPropagator().Inject(ctx, telemetry.MetadataCarrier(md))
		ctx = metadata.NewOutgoingContext(ctx, md)
		start := time.Now()
		err := invoker(ctx, fullMethod, req, reply, cc, opts...)
		code := status.Code(err)
		codeAttr := attribute.Int("rpc.grpc.status_code", int(code))
		duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(append(attrs[1:], codeAttr)...))
		span.SetAttributes(codeAttr)
		if err != nil {
			span.SetStatus(otelcodes.Error, code.String())
		}
		return err
	}
}

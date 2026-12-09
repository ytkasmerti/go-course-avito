package push_test

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/ytkasmerti/go-course-avito/internal/gateway/push"
	pushv1 "github.com/ytkasmerti/go-course-avito/internal/generated/push/v1"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type sendFunc func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)

type fakePush struct {
	pushv1.UnimplementedPushServiceServer
	send sendFunc
}

func (f *fakePush) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return f.send(ctx, req)
}

// Поднимает заглушку Push Service на свободном локальном порту и отдает ее адрес
func startFake(t *testing.T, send sendFunc) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	pushv1.RegisterPushServiceServer(srv, &fakePush{send: send})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

func newClient(t *testing.T, addr string, timeout time.Duration) *push.Client {
	t.Helper()
	c, err := push.New(addr, timeout)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c
}

// Проверяет содержимое запроса по контракту push.proto
func TestClient_RequestPosition_Success(t *testing.T) {
	tripID, driverID := uuid.New(), uuid.New()
	got := make(chan *pushv1.SendPushRequest, 1)
	addr := startFake(t, func(_ context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		got <- req
		return &pushv1.SendPushResponse{MessageId: "m1"}, nil
	})
	c := newClient(t, addr, time.Second)
	require.NoError(t, c.RequestPosition(context.Background(), tripID, driverID))

	req := <-got
	require.NotEmpty(t, req.GetRequestId())
	require.Equal(t, driverID.String(), req.GetRecipientId())
	require.Equal(t, pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, req.GetKind())
	require.Equal(t, tripID.String(), req.GetData()["trip_id"])
}

// Проверяет различение кодов: отказ по контракту отдельно, недоступность отдельно, код остается в тексте ошибки
func TestClient_RequestPosition_StatusErrors(t *testing.T) {
	tests := []struct {
		name    string
		code    codes.Code
		wantErr error
	}{
		{"invalid argument", codes.InvalidArgument, push.ErrRejected},
		{"rate limited", codes.ResourceExhausted, push.ErrUnavailable},
		{"unavailable", codes.Unavailable, push.ErrUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr := startFake(t, func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				return nil, status.Error(tt.code, "stub")
			})
			err := newClient(t, addr, time.Second).RequestPosition(context.Background(), uuid.New(), uuid.New())
			require.ErrorIs(t, err, tt.wantErr)
			require.ErrorContains(t, err, tt.code.String())
		})
	}
}

// Проверяет таймаут на вызов, медленный сервер дает DeadlineExceeded, это недоступность
func TestClient_RequestPosition_Timeout(t *testing.T) {
	addr := startFake(t, func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	err := newClient(t, addr, 50*time.Millisecond).RequestPosition(context.Background(), uuid.New(), uuid.New())
	require.ErrorIs(t, err, push.ErrUnavailable)
	require.ErrorContains(t, err, codes.DeadlineExceeded.String())
}

// Проверяет недоступный сервер, ошибка соединения тоже Unavailable
func TestClient_RequestPosition_ServerDown(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	require.NoError(t, lis.Close())

	err = newClient(t, addr, time.Second).RequestPosition(context.Background(), uuid.New(), uuid.New())
	require.ErrorIs(t, err, push.ErrUnavailable)
	require.ErrorContains(t, err, codes.Unavailable.String())
}

// Проверяет, что вызов пишет rpc.client.duration с кодом ответа и клиентский спан
func TestClient_Observability(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	addr := startFake(t, func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		return &pushv1.SendPushResponse{}, nil
	})
	c := newClient(t, addr, time.Second)
	require.NoError(t, c.RequestPosition(context.Background(), uuid.New(), uuid.New()))

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var count uint64
	for _, sm := range rm.ScopeMetrics {
		for _, metr := range sm.Metrics {
			if metr.Name != "rpc.client.duration" {
				continue
			}
			h, ok := metr.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			for _, dp := range h.DataPoints {
				code, _ := dp.Attributes.Value("rpc.grpc.status_code")
				require.EqualValues(t, codes.OK, code.AsInt64())
				count += dp.Count
			}
		}
	}
	require.EqualValues(t, 1, count)
	spans := rec.Ended()
	require.Len(t, spans, 1)
	require.Equal(t, trace.SpanKindClient, spans[0].SpanKind())
}

// Проверяет что клиентский спан уходит в метаданные вызова- сервер Push Service продолжает тот же трейс
func TestClient_PropagatesTraceContext(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	got := make(chan string, 1)
	addr := startFake(t, func(ctx context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		got <- strings.Join(md.Get("traceparent"), "")
		return &pushv1.SendPushResponse{}, nil
	})
	c := newClient(t, addr, time.Second)
	ctx, parent := otel.Tracer("test").Start(context.Background(), "parent")
	defer parent.End()

	require.NoError(t, c.RequestPosition(ctx, uuid.New(), uuid.New()))
	require.Contains(t, <-got, parent.SpanContext().TraceID().String())
}

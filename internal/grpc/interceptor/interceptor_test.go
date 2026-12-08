package interceptor_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/ytkasmerti/go-course-avito/internal/grpc/interceptor"
)

var info = &grpc.UnaryServerInfo{FullMethod: "/tripgo.trip.v1.TripService/GetTrip"}

func returning(err error) grpc.UnaryHandler {
	return func(context.Context, any) (any, error) { return "resp", err }
}

func panicking(context.Context, any) (any, error) { panic("boom") }

// проверяет что паника превращается в Internal без деталей для клиента, причина пишется в лог
func TestRecover_PanicBecomesInternal(t *testing.T) {
	var logs bytes.Buffer
	i := interceptor.Recover(slog.New(slog.NewJSONHandler(&logs, nil)))
	_, err := i(context.Background(), nil, info, panicking)
	require.Equal(t, codes.Internal, status.Code(err))
	require.NotContains(t, status.Convert(err).Message(), "boom")
	require.Contains(t, logs.String(), "boom")
	require.Contains(t, logs.String(), `"level":"ERROR"`)
}

// Проверяет что вызов без паники проходит насквозь
func TestRecover_PassThrough(t *testing.T) {
	i := interceptor.Recover(slog.New(slog.NewJSONHandler(io.Discard, nil)))
	resp, err := i(context.Background(), nil, info, returning(nil))
	require.NoError(t, err)
	require.Equal(t, "resp", resp)
}

// Проверяет уровни лога, клиентские ошибки Info, серверные Error
func TestLogging_Levels(t *testing.T) {
	tests := []struct {
		name  string
		err   error
		level string
		code  string
	}{
		{"ok", nil, "INFO", "OK"},
		{"client error", status.Error(codes.NotFound, "x"), "INFO", "NotFound"},
		{"server error", status.Error(codes.Internal, "x"), "ERROR", "Internal"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			i := interceptor.Logging(slog.New(slog.NewJSONHandler(&logs, nil)))
			_, _ = i(context.Background(), nil, info, returning(tt.err))
			require.Contains(t, logs.String(), `"level":"`+tt.level+`"`)
			require.Contains(t, logs.String(), `"code":"`+tt.code+`"`)
		})
	}
}

// Проверяет что паника, прошедшая через Logging, пишется как Internal на уровне Error
func TestLogging_PanicLoggedAsInternal(t *testing.T) {
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	_, err := interceptor.Recover(log)(context.Background(), nil, info,
		func(ctx context.Context, req any) (any, error) {
			return interceptor.Logging(log)(ctx, req, info, panicking)
		})
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, logs.String(), `"msg":"request handled"`)
	require.Contains(t, logs.String(), `"code":"Internal"`)
}

// Проверяет rpc.server.duration - код ответа в лейбле, паника считается как Internal
func TestMetrics_RecordsStatusCode(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	m, err := interceptor.Metrics()
	require.NoError(t, err)
	_, _ = m(context.Background(), nil, info, returning(status.Error(codes.NotFound, "x")))
	_, _ = interceptor.Recover(slog.New(slog.NewJSONHandler(io.Discard, nil)))(context.Background(), nil, info,
		func(ctx context.Context, req any) (any, error) { return m(ctx, req, info, panicking) })

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	got := map[int64]uint64{}
	for _, sm := range rm.ScopeMetrics {
		for _, metr := range sm.Metrics {
			if metr.Name != "rpc.server.duration" {
				continue
			}
			h, ok := metr.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			for _, dp := range h.DataPoints {
				code, _ := dp.Attributes.Value("rpc.grpc.status_code")
				method, _ := dp.Attributes.Value("rpc.method")
				require.Equal(t, "GetTrip", method.AsString())
				got[code.AsInt64()] += dp.Count
			}
		}
	}
	require.Equal(t, map[int64]uint64{int64(codes.NotFound): 1, int64(codes.Internal): 1}, got)
}

// Проверяет спан - клиентская ошибка не помечает его ошибкой, серверная помечает
func TestTracing_SpanStatus(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	i := interceptor.Tracing()
	_, _ = i(context.Background(), nil, info, returning(status.Error(codes.NotFound, "x")))
	_, _ = i(context.Background(), nil, info, returning(status.Error(codes.Internal, "x")))

	spans := rec.Ended()
	require.Len(t, spans, 2)
	require.Equal(t, info.FullMethod, spans[0].Name())
	require.Equal(t, otelcodes.Unset, spans[0].Status().Code)
	require.Equal(t, otelcodes.Error, spans[1].Status().Code)
}

// Проверяет что входящий traceparent из метаданных продолжает трейс клиента, а не начинает новый
func TestTracing_ContinuesIncomingTrace(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	md := metadata.Pairs("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
	ctx := metadata.NewIncomingContext(context.Background(), md)

	_, _ = interceptor.Tracing()(ctx, nil, info, returning(nil))

	spans := rec.Ended()
	require.Len(t, spans, 1)
	require.Equal(t, "0af7651916cd43dd8448eb211c80319c", spans[0].SpanContext().TraceID().String())
	require.Equal(t, "b7ad6b7169203331", spans[0].Parent().SpanID().String())
}

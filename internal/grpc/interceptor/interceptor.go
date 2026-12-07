package interceptor

import (
	"context"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ytkasmerti/go-course-avito/internal/infra/telemetry"
)

// Tracing снаружи, чтобы в логе паники был trace_id
// Logging и Metrics пишут результат в defer и видят панику как Internal
func Chain(log *slog.Logger) (grpc.ServerOption, error) {
	metrics, err := Metrics()
	if err != nil {
		return nil, err
	}
	return grpc.ChainUnaryInterceptor(Tracing(), Recover(log), Logging(log), metrics), nil
}

func Recover(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if p := recover(); p != nil {
				log.ErrorContext(ctx, "panic", "panic", p, "stack", string(debug.Stack()))
				resp, err = nil, status.Error(codes.Internal, "internal error")
			}
		}()
		return handler(ctx, req)
	}
}

func Tracing() grpc.UnaryServerInterceptor {
	tracer := otel.Tracer("trip-service/grpc")
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		service, method := telemetry.SplitRPCMethod(info.FullMethod)
		ctx, span := tracer.Start(ctx, info.FullMethod,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("rpc.system", "grpc"),
				attribute.String("rpc.service", service),
				attribute.String("rpc.method", method),
			))
		defer span.End()
		resp, err := handler(ctx, req)
		code := status.Code(err)
		span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
		if isServerError(code) {
			span.SetStatus(otelcodes.Error, code.String())
		}
		return resp, err
	}
}

func Logging(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		start := time.Now()
		completed := false
		defer func() {
			code := resultCode(completed, err)
			level := slog.LevelInfo
			if isServerError(code) {
				level = slog.LevelError
			}
			log.LogAttrs(ctx, level, "request handled",
				slog.String("method", info.FullMethod),
				slog.String("code", code.String()),
				slog.Int64("duration_ms", time.Since(start).Milliseconds()),
			)
		}()
		resp, err = handler(ctx, req)
		completed = true
		return resp, err
	}
}

func Metrics() (grpc.UnaryServerInterceptor, error) {
	duration, histErr := otel.Meter("trip-service/grpc").Float64Histogram("rpc.server.duration",
		metric.WithUnit("s"), metric.WithDescription("gRPC server call duration"))
	if histErr != nil {
		return nil, histErr
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		service, method := telemetry.SplitRPCMethod(info.FullMethod)
		start := time.Now()
		completed := false // отделяет нормальный выход от паники
		defer func() {
			duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
				attribute.String("rpc.service", service),
				attribute.String("rpc.method", method),
				attribute.Int("rpc.grpc.status_code", int(resultCode(completed, err))),
			))
		}()
		resp, err = handler(ctx, req)
		completed = true
		return resp, err
	}, nil
}

// Не дошедший до конца вызов это паника, клиент получит Internal от Recover
func resultCode(completed bool, err error) codes.Code {
	if !completed {
		return codes.Internal
	}
	return status.Code(err)
}

// Ошибки сервера, а не клиента, они дают Error в логе и в спане
func isServerError(c codes.Code) bool {
	switch c {
	case codes.Unknown, codes.DeadlineExceeded, codes.Unimplemented, codes.Internal, codes.Unavailable, codes.DataLoss:
		return true
	default:
		return false
	}
}

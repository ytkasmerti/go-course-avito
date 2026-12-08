package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/interceptor"
)

type GRPC struct {
	srv    *grpc.Server
	health *health.Server
	log    *slog.Logger
}

func NewGRPC(log *slog.Logger, trip tripv1.TripServiceServer) (*GRPC, error) {
	opts, err := interceptor.Chain(log)
	if err != nil {
		return nil, fmt.Errorf("init grpc interceptors: %w", err)
	}
	srv := grpc.NewServer(opts...)
	tripv1.RegisterTripServiceServer(srv, trip)
	// пустое имя сервиса это общий статус процесса, по умолчанию SERVING
	h := health.NewServer()
	h.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, h)
	reflection.Register(srv) // чтобы ходить grpcurl без proto-файлов
	return &GRPC{srv: srv, health: h, log: log}, nil
}

// Блокируется до остановки, после Shutdown возвращает nil
func (g *GRPC) Serve(lis net.Listener) error {
	g.log.Info("grpc server started", slog.String("addr", lis.Addr().String()))
	if err := g.srv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("serve grpc: %w", err)
	}
	return nil
}

// Новые вызовы не принимаем, текущие дорабатываем, по истечении ctx рвем оставшиеся
func (g *GRPC) Shutdown(ctx context.Context) error {
	g.health.Shutdown() // клиенты видят NOT_SERVING, пока дорабатываем текущие вызовы
	done := make(chan struct{})
	go func() {
		g.srv.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
		g.log.InfoContext(ctx, "grpc server stopped")
		return nil
	case <-ctx.Done():
		g.srv.Stop() // бюджет вышел - рвем соединения
		g.log.WarnContext(ctx, "grpc server stopped by timeout", slog.Any("err", ctx.Err()))
		return fmt.Errorf("grpc shutdown: %w", ctx.Err())
	}
}

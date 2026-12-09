package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/ytkasmerti/go-course-avito/internal/config"
	"github.com/ytkasmerti/go-course-avito/internal/container"
)

func main() {
	if err := run(); err != nil {
		slog.Error("service failed", "err", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	c, err := container.New(ctx, *cfg)
	if err != nil {
		return fmt.Errorf("init container: %w", err)
	}

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           c.Handler,
		ReadTimeout:       cfg.HTTPReadTimeout,
		ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout,
		WriteTimeout:      cfg.HTTPWriteTimeout,
		IdleTimeout:       cfg.HTTPIdleTimeout,
	}

	// два сервера, поэтому буфер на две ошибки: второй отправитель не должен зависнуть
	errCh := make(chan error, 2)
	go func() {
		c.Logger.Info("server started", "addr", cfg.HTTPAddr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.GRPCAddr)
		if err != nil {
			errCh <- fmt.Errorf("listen grpc: %w", err)
			return
		}
		if err := c.GRPC.Serve(lis); err != nil {
			errCh <- err
		}
	}()

	var serveErr error
	select {
	case <-ctx.Done():
		c.Logger.Info("shutdown started")
	case serveErr = <-errCh:
		c.Logger.Error("server failed", "err", serveErr)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	// HTTP и gRPC и consumer перестают принимать новые запросы и дожидаются текущих параллельно, в общем бюджете SHUTDOWN_TIMEOUT
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		if err := server.Shutdown(shutdownCtx); err != nil {
			c.Logger.Error("server shutdown", "err", err)
		}
	}()
	go func() {
		defer wg.Done()
		// долгие потоки WatchTripPositions закрываем первыми, иначе GracefulStop ждал бы их до таймаута
		c.Hub.Close()
		if err := c.GRPC.Shutdown(shutdownCtx); err != nil {
			c.Logger.Error("grpc shutdown", "err", err)
		}
	}()
	go func() {
		defer wg.Done()
		// consumer дорабатывает текущее сообщение и выходит из группы
		if err := c.Consumer.Shutdown(shutdownCtx); err != nil {
			c.Logger.Error("consumer shutdown", "err", err)
		}
	}()
	wg.Wait()

	// дальше сканер и воркеры, клиент пушей, пул БД, телеметрия
	if err := c.Shutdown(shutdownCtx); err != nil {
		c.Logger.Error("container shutdown", "err", err)
	}
	c.Logger.Info("shutdown completed")
	return serveErr
}

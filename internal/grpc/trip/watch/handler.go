//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package watch

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/ytkasmerti/go-course-avito/internal/domain/trip"
	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/convert"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/grpcerror"
	"github.com/ytkasmerti/go-course-avito/internal/hub/tripwatch"
	"github.com/ytkasmerti/go-course-avito/internal/model"
)

// Сколько после завершения поездки ждем пока клиент заберет накопленные точки
const defaultDrainTimeout = 2 * time.Second

type (
	getUsecase interface {
		Do(ctx context.Context, id uuid.UUID) (*model.Trip, error)
	}
	hub interface {
		Subscribe(tripID uuid.UUID) (*tripwatch.Subscription, error)
	}
)

type Handler struct {
	uc           getUsecase
	hub          hub
	log          *slog.Logger
	drainTimeout time.Duration
}

type Option func(*Handler)

// Меняет время, которое отводится клиенту на получение накопленных точек после завершения поездки
func WithDrainTimeout(d time.Duration) Option {
	return func(h *Handler) { h.drainTimeout = d }
}

func New(uc getUsecase, hub hub, log *slog.Logger, opts ...Option) *Handler {
	h := &Handler{uc: uc, hub: hub, log: log, drainTimeout: defaultDrainTimeout}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

func (h *Handler) Handle(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	ctx := stream.Context()
	tripID, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return grpcerror.Err(ctx, h.log, err)
	}
	// Сначала подписка, потом проверка поездки, завершение между ними не оставит поток висеть
	sub, err := h.hub.Subscribe(tripID)
	if err != nil {
		return status.Error(codes.Unavailable, "service is shutting down")
	}
	defer sub.Close()
	trip, err := h.uc.Do(ctx, tripID)
	if err != nil {
		return grpcerror.Err(ctx, h.log, err)
	}
	if domaintrip.Status(trip.Status) != domaintrip.StatusActive {
		return grpcerror.Err(ctx, h.log, domaintrip.ErrTripCompleted)
	}

	// Send может надолго застрять на клиенте, который перестал читать, поэтому отправка идет в отдельной горутине,
	// а этот цикл следит за подпиской и закрывает RPC независимо от Send
	senderDone := make(chan error, 1)
	go func() { senderDone <- send(sub, stream) }()

	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err() // клиент отвалился
	case err := <-senderDone:
		if err != nil {
			return err
		}
		return h.closeStatus(ctx, tripID, sub.Err()) // канал закрыт и опустошен
	case <-sub.Done():
		if err := sub.Err(); err != nil {
			return h.closeStatus(ctx, tripID, err) // переполнение или остановка, закрываем RPC сразу, даже если Send застрял
		}
		// поездка завершена, даем досылать накопленное, но не дольше drainTimeout
		select {
		case err := <-senderDone:
			return err
		case <-time.After(h.drainTimeout):
			return nil
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		}
	}
}

// Читает подписку и отправляет точки клиенту, выходит при закрытии канала, ошибке Send или завершении RPC
func send(sub *tripwatch.Subscription, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	for p := range sub.C {
		if err := stream.Send(convert.PositionToProto(p)); err != nil {
			return err
		}
	}
	return nil
}

func (h *Handler) closeStatus(ctx context.Context, tripID uuid.UUID, err error) error {
	switch {
	case err == nil:
		return nil // поездка завершена, поток закрывается штатно
	case errors.Is(err, tripwatch.ErrSlowConsumer):
		h.log.WarnContext(ctx, "watch subscriber dropped: too slow", slog.String("trip_id", tripID.String()))
		return status.Error(codes.ResourceExhausted, "subscriber is too slow")
	default:
		return status.Error(codes.Unavailable, "service is shutting down")
	}
}

//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package watch

import (
	"context"
	"errors"
	"log/slog"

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

type (
	getUsecase interface {
		Do(ctx context.Context, id uuid.UUID) (*model.Trip, error)
	}
	hub interface {
		Subscribe(tripID uuid.UUID) (*tripwatch.Subscription, error)
	}
)

type Handler struct {
	uc  getUsecase
	hub hub
	log *slog.Logger
}

func New(uc getUsecase, hub hub, log *slog.Logger) *Handler {
	return &Handler{uc: uc, hub: hub, log: log}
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
	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err() // клиент отвалился
		case p, ok := <-sub.C:
			if !ok {
				return h.closeStatus(ctx, tripID, sub.Err())
			}
			if err := stream.Send(convert.PositionToProto(p)); err != nil {
				return err
			}
		}
	}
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

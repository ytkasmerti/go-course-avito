//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package finish

import (
	"context"
	"log/slog"

	"github.com/google/uuid"

	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/convert"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/grpcerror"
	"github.com/ytkasmerti/go-course-avito/internal/model"
)

type finishUsecase interface {
	Do(ctx context.Context, id uuid.UUID) (*model.Trip, error)
}

type Handler struct {
	uc  finishUsecase
	log *slog.Logger
}

func New(uc finishUsecase, log *slog.Logger) *Handler {
	return &Handler{uc: uc, log: log}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, grpcerror.Err(ctx, h.log, err)
	}
	t, err := h.uc.Do(ctx, id)
	if err != nil {
		return nil, grpcerror.Err(ctx, h.log, err)
	}
	return convert.TripToProto(t), nil
}

//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package listpositions

import (
	"context"
	"log/slog"

	"github.com/google/uuid"

	domaintrip "github.com/ytkasmerti/go-course-avito/internal/domain/trip"
	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/convert"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/grpcerror"
	"github.com/ytkasmerti/go-course-avito/internal/model"
)

type listUsecase interface {
	Do(ctx context.Context, tripID uuid.UUID) ([]model.Position, error)
}

type Handler struct {
	uc  listUsecase
	log *slog.Logger
}

func New(uc listUsecase, log *slog.Logger) *Handler {
	return &Handler{uc: uc, log: log}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	// фильтры из заготовки контракта пока не поддержаны
	if req.GetFrom() != nil || req.GetTo() != nil || req.GetLimit() != 0 {
		return nil, grpcerror.Err(ctx, h.log, &domaintrip.ValidationError{Field: "filters", Message: "from, to and limit are not supported"})
	}
	tripID, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, grpcerror.Err(ctx, h.log, err)
	}
	list, err := h.uc.Do(ctx, tripID)
	if err != nil {
		return nil, grpcerror.Err(ctx, h.log, err)
	}
	resp := &tripv1.ListPositionsResponse{Positions: make([]*tripv1.Position, 0, len(list))}
	for _, p := range list {
		resp.Positions = append(resp.Positions, convert.PositionToProto(p))
	}
	return resp, nil
}

//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package addposition

import (
	"context"
	"log/slog"

	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/convert"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/grpcerror"
	"github.com/ytkasmerti/go-course-avito/internal/model"
	usecasePosition "github.com/ytkasmerti/go-course-avito/internal/usecase/position"
)

type saveUsecase interface {
	Do(ctx context.Context, in usecasePosition.SaveInput) (*model.Position, error)
}

type Handler struct {
	uc  saveUsecase
	log *slog.Logger
}

func New(uc saveUsecase, log *slog.Logger) *Handler {
	return &Handler{uc: uc, log: log}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	in, err := toInput(req)
	if err != nil {
		return nil, grpcerror.Err(ctx, h.log, err)
	}
	p, err := h.uc.Do(ctx, in)
	if err != nil {
		return nil, grpcerror.Err(ctx, h.log, err)
	}
	return convert.PositionToProto(*p), nil
}

// диапазоны координат и допустимое время проверяет домен в usecase
func toInput(req *tripv1.AddPositionRequest) (usecasePosition.SaveInput, error) {
	tripID, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return usecasePosition.SaveInput{}, err
	}
	lat, lon, err := convert.Coordinates("coordinates", req.GetCoordinates())
	if err != nil {
		return usecasePosition.SaveInput{}, err
	}
	recordedAt, err := convert.Time("recorded_at", req.GetRecordedAt())
	if err != nil {
		return usecasePosition.SaveInput{}, err
	}
	return usecasePosition.SaveInput{TripID: tripID, Latitude: lat, Longitude: lon, RecordedAt: recordedAt}, nil
}

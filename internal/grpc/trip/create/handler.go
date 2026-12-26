//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package create

import (
	"context"
	"log/slog"

	"github.com/google/uuid"

	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/convert"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/grpcerror"
	"github.com/ytkasmerti/go-course-avito/internal/model"
	usecaseCreate "github.com/ytkasmerti/go-course-avito/internal/usecase/trip/create"
)

type createUsecase interface {
	Do(ctx context.Context, in usecaseCreate.Input, idemKey *uuid.UUID) (*model.Trip, bool, error)
}

type Handler struct {
	uc  createUsecase
	log *slog.Logger
}

func New(uc createUsecase, log *slog.Logger) *Handler {
	return &Handler{uc: uc, log: log}
}

func (h *Handler) Handle(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	in, err := toInput(req)
	if err != nil {
		return nil, grpcerror.Err(ctx, h.log, err)
	}
	// Idempotency-Key есть только в HTTP-контракте, по gRPC создаем без ключа
	t, _, err := h.uc.Do(ctx, in, nil)
	if err != nil {
		return nil, grpcerror.Err(ctx, h.log, err)
	}
	return convert.TripToProto(t), nil
}

// Здесь только наличие полей, правила допустимости проверяет домен в usecase
func toInput(req *tripv1.CreateTripRequest) (usecaseCreate.Input, error) {
	userID, err := convert.UUID("user_id", req.GetUserId())
	if err != nil {
		return usecaseCreate.Input{}, err
	}
	driverID, err := convert.UUID("driver_id", req.GetDriverId())
	if err != nil {
		return usecaseCreate.Input{}, err
	}
	startLat, startLon, err := convert.Coordinates("start_point", req.GetStartPoint())
	if err != nil {
		return usecaseCreate.Input{}, err
	}
	endLat, endLon, err := convert.Coordinates("end_point", req.GetEndPoint())
	if err != nil {
		return usecaseCreate.Input{}, err
	}
	return usecaseCreate.Input{
		UserID:         userID,
		DriverID:       driverID,
		StartLatitude:  startLat,
		StartLongitude: startLon,
		EndLatitude:    endLat,
		EndLongitude:   endLon,
		Price:          req.GetPrice(),
	}, nil
}

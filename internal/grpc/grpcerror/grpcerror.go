package grpcerror

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/ytkasmerti/go-course-avito/internal/domain/trip"
)

// единственное место, где доменная ошибка превращается в gRPC-статус, зеркало domainerror.Problem в HTTP-слое
// причину внутренней ошибки пишем в лог один раз, клиенту детали не отдаем
func Err(ctx context.Context, log *slog.Logger, err error) error {
	var ve *domaintrip.ValidationError
	switch {
	case errors.As(err, &ve):
		return status.Error(codes.InvalidArgument, ve.Error())
	case errors.Is(err, domaintrip.ErrTripNotFound):
		return status.Error(codes.NotFound, "trip not found")
	case errors.Is(err, domaintrip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "trip already completed")
	case errors.Is(err, domaintrip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "driver already has an active trip")
	default:
		log.ErrorContext(ctx, "request failed", slog.Any("err", err))
		return status.Error(codes.Internal, "internal error")
	}
}

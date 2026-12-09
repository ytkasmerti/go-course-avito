package create_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/ytkasmerti/go-course-avito/internal/domain/trip"
	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/trip/create"
	"github.com/ytkasmerti/go-course-avito/internal/model"
	usecaseCreate "github.com/ytkasmerti/go-course-avito/internal/usecase/trip/create"
)

func newHandler(t *testing.T) (*create.Handler, *MockcreateUsecase) {
	t.Helper()
	uc := NewMockcreateUsecase(gomock.NewController(t))
	return create.New(uc, slog.New(slog.NewJSONHandler(io.Discard, nil))), uc
}

func validRequest() *tripv1.CreateTripRequest {
	return &tripv1.CreateTripRequest{
		UserId:     uuid.NewString(),
		DriverId:   uuid.NewString(),
		StartPoint: &tripv1.Coordinates{Latitude: 59.9398, Longitude: 30.3146},
		EndPoint:   &tripv1.Coordinates{Latitude: 59.929, Longitude: 30.3626},
		Price:      1450,
	}
}

// Проверяет что поля запроса доходят до usecase, поездка конвертируется в ответ
func TestHandler_Success(t *testing.T) {
	h, uc := newHandler(t)
	req := validRequest()
	trip := &model.Trip{ID: uuid.New(), Status: "active", Price: 1450}
	uc.EXPECT().Do(gomock.Any(), usecaseCreate.Input{
		UserID: uuid.MustParse(req.GetUserId()), DriverID: uuid.MustParse(req.GetDriverId()),
		StartLatitude: 59.9398, StartLongitude: 30.3146,
		EndLatitude: 59.929, EndLongitude: 30.3626, Price: 1450,
	}, gomock.Nil()).Return(trip, false, nil)

	got, err := h.Handle(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, trip.ID.String(), got.GetId())
	require.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, got.GetStatus())
}

// Проверяет запросы без обязательных полей, usecase не вызывается
func TestHandler_InvalidRequest(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*tripv1.CreateTripRequest)
	}{
		{"bad user_id", func(r *tripv1.CreateTripRequest) { r.UserId = "x" }},
		{"bad driver_id", func(r *tripv1.CreateTripRequest) { r.DriverId = "" }},
		{"no start_point", func(r *tripv1.CreateTripRequest) { r.StartPoint = nil }},
		{"no end_point", func(r *tripv1.CreateTripRequest) { r.EndPoint = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, _ := newHandler(t)
			req := validRequest()
			tt.mutate(req)
			_, err := h.Handle(context.Background(), req)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
		})
	}
}

// Проверяет маппинг всех доменных ошибок usecase в коды из таблицы п. 4.1
func TestHandler_ErrorCodes(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"validation", &domaintrip.ValidationError{Field: "price", Message: "must be >= 0"}, codes.InvalidArgument},
		{"not found", domaintrip.ErrTripNotFound, codes.NotFound},
		{"completed", domaintrip.ErrTripCompleted, codes.FailedPrecondition},
		{"driver busy", domaintrip.ErrDriverBusy, codes.AlreadyExists},
		{"other", errors.New("db down"), codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, uc := newHandler(t)
			uc.EXPECT().Do(gomock.Any(), gomock.Any(), gomock.Nil()).Return(nil, false, tt.err)
			_, err := h.Handle(context.Background(), validRequest())
			require.Equal(t, tt.want, status.Code(err))
		})
	}
}

package get_test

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
	"github.com/ytkasmerti/go-course-avito/internal/grpc/trip/get"
	"github.com/ytkasmerti/go-course-avito/internal/model"
)

func newHandler(t *testing.T) (*get.Handler, *MockgetUsecase) {
	t.Helper()
	uc := NewMockgetUsecase(gomock.NewController(t))
	return get.New(uc, slog.New(slog.NewJSONHandler(io.Discard, nil))), uc
}

// Проверяет что поездка из usecase конвертируется в ответ
func TestHandler_Success(t *testing.T) {
	h, uc := newHandler(t)
	trip := &model.Trip{ID: uuid.New(), DriverID: uuid.New(), Status: "active"}
	uc.EXPECT().Do(gomock.Any(), trip.ID).Return(trip, nil)

	got, err := h.Handle(context.Background(), &tripv1.GetTripRequest{TripId: trip.ID.String()})
	require.NoError(t, err)
	require.Equal(t, trip.ID.String(), got.GetId())
	require.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, got.GetStatus())
}

// Проверяет невалидный trip_id, usecase не вызывается
func TestHandler_InvalidID(t *testing.T) {
	h, _ := newHandler(t)
	_, err := h.Handle(context.Background(), &tripv1.GetTripRequest{TripId: "not-a-uuid"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

// Проверяет маппинг всех доменных ошибок usecase в коды из таблицы п. 4.1
func TestHandler_ErrorCodes(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"validation", &domaintrip.ValidationError{Field: "trip_id", Message: "bad"}, codes.InvalidArgument},
		{"not found", domaintrip.ErrTripNotFound, codes.NotFound},
		{"completed", domaintrip.ErrTripCompleted, codes.FailedPrecondition},
		{"driver busy", domaintrip.ErrDriverBusy, codes.AlreadyExists},
		{"other", errors.New("db down"), codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, uc := newHandler(t)
			uc.EXPECT().Do(gomock.Any(), gomock.Any()).Return(nil, tt.err)
			_, err := h.Handle(context.Background(), &tripv1.GetTripRequest{TripId: uuid.NewString()})
			require.Equal(t, tt.want, status.Code(err))
		})
	}
}

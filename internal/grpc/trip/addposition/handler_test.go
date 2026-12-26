package addposition_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/ytkasmerti/go-course-avito/internal/domain/trip"
	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/trip/addposition"
	"github.com/ytkasmerti/go-course-avito/internal/model"
	usecasePosition "github.com/ytkasmerti/go-course-avito/internal/usecase/position"
)

var recordedAt = time.Date(2026, 8, 24, 12, 0, 5, 0, time.UTC)

func newHandler(t *testing.T) (*addposition.Handler, *MocksaveUsecase) {
	t.Helper()
	uc := NewMocksaveUsecase(gomock.NewController(t))
	return addposition.New(uc, slog.New(slog.NewJSONHandler(io.Discard, nil))), uc
}

func validRequest() *tripv1.AddPositionRequest {
	return &tripv1.AddPositionRequest{
		TripId:      uuid.NewString(),
		Coordinates: &tripv1.Coordinates{Latitude: 59.935, Longitude: 30.335},
		RecordedAt:  timestamppb.New(recordedAt),
	}
}

// Проверяет что поля доходят до usecase, сохраненная точка конвертируется в ответ
func TestHandler_Success(t *testing.T) {
	h, uc := newHandler(t)
	req := validRequest()
	tripID := uuid.MustParse(req.GetTripId())
	uc.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, in usecasePosition.SaveInput) (*model.Position, error) {
			require.Equal(t, tripID, in.TripID)
			require.Equal(t, 59.935, in.Latitude)
			require.Equal(t, 30.335, in.Longitude)
			require.True(t, in.RecordedAt.Equal(recordedAt))
			return &model.Position{ID: 42, TripID: tripID, Latitude: in.Latitude, Longitude: in.Longitude, RecordedAt: in.RecordedAt}, nil
		})

	got, err := h.Handle(context.Background(), req)
	require.NoError(t, err)
	require.EqualValues(t, 42, got.GetId())
	require.Equal(t, tripID.String(), got.GetTripId())
	require.True(t, got.GetRecordedAt().AsTime().Equal(recordedAt))
}

// Проверяет запросы без обязательных полей, usecase не вызывается
func TestHandler_InvalidRequest(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*tripv1.AddPositionRequest)
	}{
		{"bad trip_id", func(r *tripv1.AddPositionRequest) { r.TripId = "x" }},
		{"no coordinates", func(r *tripv1.AddPositionRequest) { r.Coordinates = nil }},
		{"no recorded_at", func(r *tripv1.AddPositionRequest) { r.RecordedAt = nil }},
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
		{"validation", &domaintrip.ValidationError{Field: "recorded_at", Message: "bad"}, codes.InvalidArgument},
		{"not found", domaintrip.ErrTripNotFound, codes.NotFound},
		{"completed", domaintrip.ErrTripCompleted, codes.FailedPrecondition},
		{"driver busy", domaintrip.ErrDriverBusy, codes.AlreadyExists},
		{"other", errors.New("db down"), codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, uc := newHandler(t)
			uc.EXPECT().Do(gomock.Any(), gomock.Any()).Return(nil, tt.err)
			_, err := h.Handle(context.Background(), validRequest())
			require.Equal(t, tt.want, status.Code(err))
		})
	}
}

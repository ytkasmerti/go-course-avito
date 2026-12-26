package listpositions_test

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
	"github.com/ytkasmerti/go-course-avito/internal/grpc/trip/listpositions"
	"github.com/ytkasmerti/go-course-avito/internal/model"
)

func newHandler(t *testing.T) (*listpositions.Handler, *MocklistUsecase) {
	t.Helper()
	uc := NewMocklistUsecase(gomock.NewController(t))
	return listpositions.New(uc, slog.New(slog.NewJSONHandler(io.Discard, nil))), uc
}

// Проверяет что порядок точек из usecase сохраняется
func TestHandler_Success(t *testing.T) {
	h, uc := newHandler(t)
	tripID := uuid.New()
	at := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	uc.EXPECT().Do(gomock.Any(), tripID).Return([]model.Position{
		{ID: 1, TripID: tripID, Latitude: 59.9, Longitude: 30.3, RecordedAt: at},
		{ID: 2, TripID: tripID, Latitude: 59.8, Longitude: 30.2, RecordedAt: at.Add(time.Minute)},
	}, nil)

	got, err := h.Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: tripID.String()})
	require.NoError(t, err)
	require.Len(t, got.GetPositions(), 2)
	require.EqualValues(t, 1, got.GetPositions()[0].GetId())
	require.EqualValues(t, 2, got.GetPositions()[1].GetId())
}

// Проверяет пустой маршрут, ответ без точек и без ошибки
func TestHandler_Empty(t *testing.T) {
	h, uc := newHandler(t)
	uc.EXPECT().Do(gomock.Any(), gomock.Any()).Return(nil, nil)
	got, err := h.Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: uuid.NewString()})
	require.NoError(t, err)
	require.Empty(t, got.GetPositions())
}

// Проверяет невалидный trip_id, usecase не вызывается
func TestHandler_InvalidID(t *testing.T) {
	h, _ := newHandler(t)
	_, err := h.Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: "x"})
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
			_, err := h.Handle(context.Background(), &tripv1.ListPositionsRequest{TripId: uuid.NewString()})
			require.Equal(t, tt.want, status.Code(err))
		})
	}
}

// Проверяет, что фильтры from, to и limit из контракта не игнорируются молча, а отклоняются
func TestHandler_FiltersNotSupported(t *testing.T) {
	h, _ := newHandler(t)
	for _, req := range []*tripv1.ListPositionsRequest{
		{TripId: uuid.NewString(), From: timestamppb.Now()},
		{TripId: uuid.NewString(), To: timestamppb.Now()},
		{TripId: uuid.NewString(), Limit: 10},
	} {
		_, err := h.Handle(context.Background(), req)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
}

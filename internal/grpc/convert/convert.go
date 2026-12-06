package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/ytkasmerti/go-course-avito/internal/domain/trip"
	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/model"
)

// Разбирает идентификатор из запроса, ошибка уходит как валидация
func UUID(field, s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil, &domaintrip.ValidationError{Field: field, Message: "must be a valid UUID"}
	}
	return id, nil
}

// Достает широту и долготу, отсутствие точки целиком это ошибка валидации
// Диапазоны проверяет домен, здесь только наличие
func Coordinates(field string, c *tripv1.Coordinates) (lat, lon float64, err error) {
	if c == nil {
		return 0, 0, &domaintrip.ValidationError{Field: field, Message: "required"}
	}
	return c.GetLatitude(), c.GetLongitude(), nil
}

// Разбирает Timestamp, отсутствующий или некорректный это ошибка валидации
func Time(field string, ts *timestamppb.Timestamp) (time.Time, error) {
	if ts == nil {
		return time.Time{}, &domaintrip.ValidationError{Field: field, Message: "required"}
	}
	if err := ts.CheckValid(); err != nil {
		return time.Time{}, &domaintrip.ValidationError{Field: field, Message: "invalid timestamp"}
	}
	return ts.AsTime(), nil
}

func TripToProto(t *model.Trip) *tripv1.Trip {
	if t == nil {
		return nil
	}
	return &tripv1.Trip{
		Id:             t.ID.String(),
		UserId:         t.UserID.String(),
		DriverId:       t.DriverID.String(),
		StartPoint:     &tripv1.Coordinates{Latitude: t.StartLatitude, Longitude: t.StartLongitude},
		EndPoint:       &tripv1.Coordinates{Latitude: t.EndLatitude, Longitude: t.EndLongitude},
		Price:          t.Price,
		Status:         statusToProto(t.Status),
		StartedAt:      timestamp(t.StartedAt),
		FinishedAt:     timestampPtr(t.FinishedAt),
		LastPositionAt: timestampPtr(t.LastPositionAt),
	}
}

func PositionToProto(p model.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          p.ID,
		TripId:      p.TripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: p.Latitude, Longitude: p.Longitude},
		RecordedAt:  timestamp(p.RecordedAt),
	}
}

// Нулевое время превращается в nil
func timestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func timestampPtr(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamp(*t)
}

// Неизвестный статус, отдаем UNSPECIFIED
func statusToProto(s string) tripv1.TripStatus {
	switch domaintrip.Status(s) {
	case domaintrip.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domaintrip.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

package convert_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	domaintrip "github.com/ytkasmerti/go-course-avito/internal/domain/trip"
	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/convert"
	"github.com/ytkasmerti/go-course-avito/internal/model"
)

// проверяет конвертацию поездки в proto (поля, статус, времена)
func TestTripToProto(t *testing.T) {
	started := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	finished := started.Add(time.Hour)
	tr := &model.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		StartLatitude: 59.9, StartLongitude: 30.3, EndLatitude: 59.8, EndLongitude: 30.2,
		Price: 1450, Status: "completed", StartedAt: started, FinishedAt: &finished,
	}
	got := convert.TripToProto(tr)
	require.Equal(t, tr.ID.String(), got.GetId())
	require.Equal(t, 59.9, got.GetStartPoint().GetLatitude())
	require.Equal(t, 30.2, got.GetEndPoint().GetLongitude())
	require.EqualValues(t, 1450, got.GetPrice())
	require.Equal(t, tripv1.TripStatus_TRIP_STATUS_COMPLETED, got.GetStatus())
	require.True(t, got.GetStartedAt().AsTime().Equal(started))
	require.True(t, got.GetFinishedAt().AsTime().Equal(finished))
	require.Nil(t, got.GetLastPositionAt()) // координат не было
}

// проверяет nil и нулевые значения (nil поездка, нулевое время, неизвестный статус)
func TestTripToProto_NilAndZero(t *testing.T) {
	require.Nil(t, convert.TripToProto(nil))
	got := convert.TripToProto(&model.Trip{ID: uuid.New(), Status: "weird"})
	require.Nil(t, got.GetStartedAt())
	require.Nil(t, got.GetFinishedAt())
	require.Equal(t, tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED, got.GetStatus())
}

// проверяет путь туда и обратно для координаты, домен - proto - домен
func TestPositionRoundTrip(t *testing.T) {
	at := time.Date(2026, 8, 24, 12, 0, 5, 0, time.UTC)
	tripID := uuid.New()
	p := convert.PositionToProto(model.Position{ID: 42, TripID: tripID, Latitude: 59.935, Longitude: 30.335, RecordedAt: at})

	id, err := convert.UUID("trip_id", p.GetTripId())
	require.NoError(t, err)
	lat, lon, err := convert.Coordinates("coordinates", p.GetCoordinates())
	require.NoError(t, err)
	gotAt, err := convert.Time("recorded_at", p.GetRecordedAt())
	require.NoError(t, err)

	require.Equal(t, tripID, id)
	require.Equal(t, 59.935, lat)
	require.Equal(t, 30.335, lon)
	require.True(t, gotAt.Equal(at))
	require.EqualValues(t, 42, p.GetId())
}

// проверяет что пустые и битые значения из запроса дают ошибку валидации
func TestFromProto_Invalid(t *testing.T) {
	_, err := convert.UUID("trip_id", "not-a-uuid")
	requireValidation(t, err)
	_, _, err = convert.Coordinates("coordinates", nil)
	requireValidation(t, err)
	_, err = convert.Time("recorded_at", nil)
	requireValidation(t, err)
	_, err = convert.Time("recorded_at", &timestamppb.Timestamp{Seconds: 1 << 60})
	requireValidation(t, err)
}

func requireValidation(t *testing.T, err error) {
	t.Helper()
	var ve *domaintrip.ValidationError
	require.True(t, errors.As(err, &ve))
}

package tripcommands_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	"github.com/ytkasmerti/go-course-avito/internal/consumer/tripcommands"
	domaintrip "github.com/ytkasmerti/go-course-avito/internal/domain/trip"
	"github.com/ytkasmerti/go-course-avito/internal/infra/kafka"
	"github.com/ytkasmerti/go-course-avito/internal/model"
	usecaseCreate "github.com/ytkasmerti/go-course-avito/internal/usecase/trip/create"
)

const (
	commandsTopic = "trip.commands.v1"
	dlqTopic      = "trip.commands.v1.dlq"
)

var (
	userID   = uuid.New()
	driverID = uuid.New()
)

type fixture struct {
	h      *tripcommands.Handler
	create *MockcreateUsecase
	inbox  *MockinboxRepository
	dlq    *MockdlqPublisher
	reader *sdkmetric.ManualReader
	logs   *bytes.Buffer
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	tx := NewMocktxManager(ctrl)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }).
		AnyTimes()
	f := &fixture{
		create: NewMockcreateUsecase(ctrl),
		inbox:  NewMockinboxRepository(ctrl),
		dlq:    NewMockdlqPublisher(ctrl),
		reader: reader,
		logs:   &bytes.Buffer{},
	}
	h, err := tripcommands.New(f.create, f.inbox, tx, f.dlq, dlqTopic, slog.New(slog.NewJSONHandler(f.logs, nil)))
	require.NoError(t, err)
	f.h = h
	return f
}

func (f *fixture) consumed(t *testing.T, result string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, f.reader.Collect(context.Background(), &rm))
	var sum int64
	for _, sm := range rm.ScopeMetrics {
		for _, metr := range sm.Metrics {
			if metr.Name != "tripgo.commands.consumed" {
				continue
			}
			data, ok := metr.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range data.DataPoints {
				if r, _ := dp.Attributes.Value("result"); r.AsString() == result {
					sum += dp.Value
				}
			}
		}
	}
	return sum
}

// Ожидает отправку в DLQ с заполненными заголовками, сообщение уезжает как есть
func (f *fixture) expectDLQ(t *testing.T, msg kafka.Message, reason string) {
	t.Helper()
	f.dlq.EXPECT().Publish(gomock.Any(), dlqTopic, msg.Key, msg.Value, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, _, _ []byte, h map[string]string) error {
			require.Equal(t, reason, h["dlq.reason"])
			require.NotEmpty(t, h["dlq.error"])
			require.Equal(t, commandsTopic, h["dlq.original_topic"])
			require.Equal(t, "2", h["dlq.original_partition"])
			require.Equal(t, "17", h["dlq.original_offset"])
			_, err := time.Parse(time.RFC3339, h["dlq.occurred_at"])
			require.NoError(t, err)
			require.Equal(t, "application/json", h["content-type"]) // исходные заголовки сохраняются
			return nil
		})
}

func message(value string) kafka.Message {
	return kafka.Message{
		Topic: commandsTopic, Partition: 2, Offset: 17,
		Key: []byte(driverID.String()), Value: []byte(value),
		Headers: map[string]string{"content-type": "application/json"},
	}
}

func commandJSONWith(commandID uuid.UUID, endPoint string) string {
	return fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,`+
		`"start_point":{"latitude":59.9398,"longitude":30.3146}%s,"price":1450,"issued_at":"2026-08-24T12:00:00Z"}`,
		commandID, userID, driverID, endPoint)
}

func commandJSON(commandID uuid.UUID) string {
	return commandJSONWith(commandID, `,"end_point":{"latitude":59.929,"longitude":30.3626}`)
}

// Проверяет валидную команду - поездка создается, command_id пишется в inbox, DLQ не используется
func TestHandler_ValidCommandCreatesTrip(t *testing.T) {
	f := newFixture(t)
	cmdID := uuid.New()
	trip := &model.Trip{ID: uuid.New()}
	f.inbox.EXPECT().IsCommandProcessed(gomock.Any(), cmdID).Return(false, nil)
	f.create.EXPECT().Do(gomock.Any(), gomock.Any(), gomock.Nil()).DoAndReturn(
		func(_ context.Context, in usecaseCreate.Input, _ *uuid.UUID) (*model.Trip, bool, error) {
			require.Equal(t, userID, in.UserID)
			require.Equal(t, driverID, in.DriverID)
			require.Equal(t, 59.9398, in.StartLatitude)
			require.Equal(t, 30.3626, in.EndLongitude)
			require.EqualValues(t, 1450, in.Price)
			return trip, false, nil
		})
	f.inbox.EXPECT().MarkCommandProcessed(gomock.Any(), cmdID, trip.ID).Return(true, nil)

	require.NoError(t, f.h.Handle(context.Background(), message(commandJSON(cmdID))))
	require.EqualValues(t, 1, f.consumed(t, "ok"))
}

// Проверяет повтор команды -поездка не создается, оффсет можно коммитить
func TestHandler_DuplicateCommand(t *testing.T) {
	f := newFixture(t)
	cmdID := uuid.New()
	f.inbox.EXPECT().IsCommandProcessed(gomock.Any(), cmdID).Return(true, nil)

	require.NoError(t, f.h.Handle(context.Background(), message(commandJSON(cmdID))))
	require.EqualValues(t, 1, f.consumed(t, "duplicate"))
	require.EqualValues(t, 0, f.consumed(t, "ok"))
}

// Проверяет гонку - параллельная обработка записала command_id раньше, это повтор, а не ошибка
func TestHandler_DuplicateDetectedOnInsert(t *testing.T) {
	f := newFixture(t)
	cmdID := uuid.New()
	trip := &model.Trip{ID: uuid.New()}
	f.inbox.EXPECT().IsCommandProcessed(gomock.Any(), cmdID).Return(false, nil)
	f.create.EXPECT().Do(gomock.Any(), gomock.Any(), gomock.Nil()).Return(trip, false, nil)
	f.inbox.EXPECT().MarkCommandProcessed(gomock.Any(), cmdID, trip.ID).Return(false, nil)

	require.NoError(t, f.h.Handle(context.Background(), message(commandJSON(cmdID))))
	require.EqualValues(t, 1, f.consumed(t, "duplicate"))
}

// Проверяет, что любая необработанная команда уезжает в DLQ с причиной и без повторов
func TestHandler_FailuresGoToDLQ(t *testing.T) {
	cmdID := uuid.New()
	known := func(f *fixture) { f.inbox.EXPECT().IsCommandProcessed(gomock.Any(), cmdID).Return(false, nil) }
	tests := []struct {
		name   string
		value  string
		setup  func(f *fixture)
		reason string
	}{
		{"invalid json", `{not json`, func(*fixture) {}, "invalid_json"},
		{"missing end_point", commandJSONWith(cmdID, ""), func(*fixture) {}, "invalid_command"},
		{"domain validation", commandJSON(cmdID), func(f *fixture) {
			known(f)
			f.create.EXPECT().Do(gomock.Any(), gomock.Any(), gomock.Nil()).
				Return(nil, false, &domaintrip.ValidationError{Field: "price", Message: "must be >= 0"})
		}, "validation_failed"},
		{"driver busy", commandJSON(cmdID), func(f *fixture) {
			known(f)
			f.create.EXPECT().Do(gomock.Any(), gomock.Any(), gomock.Nil()).Return(nil, false, domaintrip.ErrDriverBusy)
		}, "driver_busy"},
		{"db error", commandJSON(cmdID), func(f *fixture) {
			known(f)
			f.create.EXPECT().Do(gomock.Any(), gomock.Any(), gomock.Nil()).Return(nil, false, errors.New("db down"))
		}, "processing_failed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			tt.setup(f)
			msg := message(tt.value)
			f.expectDLQ(t, msg, tt.reason)

			require.NoError(t, f.h.Handle(context.Background(), msg))
			require.EqualValues(t, 1, f.consumed(t, "dlq"))
			require.Contains(t, f.logs.String(), `"level":"ERROR"`)
			require.Contains(t, f.logs.String(), "command sent to dlq")
		})
	}
}

// Проверяет, что если не удалось отправить в DLQ, обработчик возвращает ошибку
func TestHandler_DLQPublishFailure(t *testing.T) {
	f := newFixture(t)
	boom := errors.New("broker down")
	f.dlq.EXPECT().Publish(gomock.Any(), dlqTopic, gomock.Any(), gomock.Any(), gomock.Any()).Return(boom)

	err := f.h.Handle(context.Background(), message(`{not json`))
	require.ErrorIs(t, err, boom)
	require.EqualValues(t, 0, f.consumed(t, "dlq"))
}

// Проверяет, что битое сообщение не блокирует следующие, за ним валидная команда создает поездку
func TestHandler_BrokenMessageDoesNotBlockNext(t *testing.T) {
	f := newFixture(t)
	cmdID := uuid.New()
	trip := &model.Trip{ID: uuid.New()}
	f.dlq.EXPECT().Publish(gomock.Any(), dlqTopic, gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
	f.inbox.EXPECT().IsCommandProcessed(gomock.Any(), cmdID).Return(false, nil)
	f.create.EXPECT().Do(gomock.Any(), gomock.Any(), gomock.Nil()).Return(trip, false, nil)
	f.inbox.EXPECT().MarkCommandProcessed(gomock.Any(), cmdID, trip.ID).Return(true, nil)

	require.NoError(t, f.h.Handle(context.Background(), message(`{not json`)))
	require.NoError(t, f.h.Handle(context.Background(), message(commandJSON(cmdID))))
	require.EqualValues(t, 1, f.consumed(t, "dlq"))
	require.EqualValues(t, 1, f.consumed(t, "ok"))
}

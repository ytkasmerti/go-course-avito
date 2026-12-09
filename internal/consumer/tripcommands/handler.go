//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	domaintrip "github.com/ytkasmerti/go-course-avito/internal/domain/trip"
	"github.com/ytkasmerti/go-course-avito/internal/infra/kafka"
	"github.com/ytkasmerti/go-course-avito/internal/model"
	usecaseCreate "github.com/ytkasmerti/go-course-avito/internal/usecase/trip/create"
)

const (
	resultOK        = "ok"
	resultDuplicate = "duplicate"
	resultDLQ       = "dlq"
	// значения dlq.reason
	reasonInvalidJSON    = "invalid_json"
	reasonInvalidCommand = "invalid_command"
	reasonValidation     = "validation_failed"
	reasonDriverBusy     = "driver_busy"
	reasonProcessing     = "processing_failed"
)

// Повтор команды, поездку не создаем, оффсет коммитим
var errDuplicate = errors.New("command already processed")

type (
	createUsecase interface {
		Do(ctx context.Context, in usecaseCreate.Input, idemKey *uuid.UUID) (*model.Trip, bool, error)
	}
	inboxRepository interface {
		IsCommandProcessed(ctx context.Context, commandID uuid.UUID) (bool, error)
		MarkCommandProcessed(ctx context.Context, commandID, tripID uuid.UUID) (bool, error)
	}
	txManager interface {
		Do(ctx context.Context, fn func(ctx context.Context) error) error
	}
	dlqPublisher interface {
		Publish(ctx context.Context, topic string, key, value []byte, headers map[string]string) error
	}
)

type Handler struct {
	create   createUsecase
	inbox    inboxRepository
	tx       txManager
	dlq      dlqPublisher
	dlqTopic string
	log      *slog.Logger
	consumed metric.Int64Counter
}

func New(create createUsecase, inbox inboxRepository, tx txManager, dlq dlqPublisher, dlqTopic string, log *slog.Logger) (*Handler, error) {
	consumed, err := otel.Meter("trip-service/commands").Int64Counter("tripgo.commands.consumed",
		metric.WithDescription("Command processing results"))
	if err != nil {
		return nil, fmt.Errorf("init commands metrics: %w", err)
	}
	return &Handler{create: create, inbox: inbox, tx: tx, dlq: dlq, dlqTopic: dlqTopic, log: log, consumed: consumed}, nil
}

// Тело команды по контракту, неизвестные поля игнорируем
type command struct {
	CommandID  uuid.UUID `json:"command_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	StartPoint *point    `json:"start_point"`
	EndPoint   *point    `json:"end_point"`
	Price      *int64    `json:"price"`
	IssuedAt   time.Time `json:"issued_at"`
}

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

func (p *point) complete() bool { return p != nil && p.Latitude != nil && p.Longitude != nil }

// Наличие полей проверяем здесь, диапазоны и ненулевые UUID проверяет домен в usecase, как для POST /api/v1/trips
func (c command) input() (usecaseCreate.Input, error) {
	switch {
	case c.CommandID == uuid.Nil:
		return usecaseCreate.Input{}, errors.New("command_id is required")
	case !c.StartPoint.complete():
		return usecaseCreate.Input{}, errors.New("start_point is required")
	case !c.EndPoint.complete():
		return usecaseCreate.Input{}, errors.New("end_point is required")
	case c.Price == nil:
		return usecaseCreate.Input{}, errors.New("price is required")
	case c.IssuedAt.IsZero():
		return usecaseCreate.Input{}, errors.New("issued_at is required")
	}
	return usecaseCreate.Input{
		UserID:         c.UserID,
		DriverID:       c.DriverID,
		StartLatitude:  *c.StartPoint.Latitude,
		StartLongitude: *c.StartPoint.Longitude,
		EndLatitude:    *c.EndPoint.Latitude,
		EndLongitude:   *c.EndPoint.Longitude,
		Price:          *c.Price,
	}, nil
}

// Возвращает nil, если сообщение обработано, было повтором или уехало в DLQ
// Ошибка только если не удалось отправить в DLQ, тогда сообщение нельзя коммитить
func (h *Handler) Handle(ctx context.Context, msg kafka.Message) error {
	reason, err := h.process(ctx, msg)
	switch {
	case err == nil:
		h.count(ctx, resultOK)
		return nil
	case errors.Is(err, errDuplicate):
		h.count(ctx, resultDuplicate)
		h.log.InfoContext(ctx, "duplicate command skipped",
			slog.Int("partition", int(msg.Partition)), slog.Int64("offset", msg.Offset))
		return nil
	default:
		return h.toDLQ(ctx, msg, reason, err)
	}
}

func (h *Handler) process(ctx context.Context, msg kafka.Message) (string, error) {
	var cmd command
	if err := json.Unmarshal(msg.Value, &cmd); err != nil {
		return reasonInvalidJSON, err
	}
	in, err := cmd.input()
	if err != nil {
		return reasonInvalidCommand, err
	}
	// Проверка inbox, создание поездки и запись command_id в одной транзакции, повтор не создаст вторую поездку
	err = h.tx.Do(ctx, func(ctx context.Context) error {
		done, err := h.inbox.IsCommandProcessed(ctx, cmd.CommandID)
		if err != nil {
			return err
		}
		if done {
			return errDuplicate
		}
		trip, _, err := h.create.Do(ctx, in, nil)
		if err != nil {
			return err
		}
		inserted, err := h.inbox.MarkCommandProcessed(ctx, cmd.CommandID, trip.ID)
		if err != nil {
			return err
		}
		if !inserted {
			return errDuplicate // параллельная обработка успела раньше, транзакция откатывает созданную поездку
		}
		return nil
	})
	return reasonFor(err), err
}

func reasonFor(err error) string {
	var ve *domaintrip.ValidationError
	switch {
	case err == nil, errors.Is(err, errDuplicate):
		return ""
	case errors.As(err, &ve):
		return reasonValidation
	case errors.Is(err, domaintrip.ErrDriverBusy):
		return reasonDriverBusy
	default:
		return reasonProcessing
	}
}

// Сообщение уезжает как есть + заголовки dlq.*
func (h *Handler) toDLQ(ctx context.Context, msg kafka.Message, reason string, cause error) error {
	headers := make(map[string]string, len(msg.Headers)+6)
	maps.Copy(headers, msg.Headers)
	headers["dlq.reason"] = reason
	headers["dlq.error"] = cause.Error()
	headers["dlq.original_topic"] = msg.Topic
	headers["dlq.original_partition"] = strconv.Itoa(int(msg.Partition))
	headers["dlq.original_offset"] = strconv.FormatInt(msg.Offset, 10)
	headers["dlq.occurred_at"] = time.Now().UTC().Format(time.RFC3339)
	if err := h.dlq.Publish(ctx, h.dlqTopic, msg.Key, msg.Value, headers); err != nil {
		return fmt.Errorf("publish to dlq: %w", err)
	}
	h.count(ctx, resultDLQ)
	h.log.ErrorContext(ctx, "command sent to dlq",
		slog.String("reason", reason),
		slog.String("topic", msg.Topic),
		slog.Int("partition", int(msg.Partition)),
		slog.Int64("offset", msg.Offset),
		slog.Any("err", cause))
	return nil
}

func (h *Handler) count(ctx context.Context, result string) {
	h.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

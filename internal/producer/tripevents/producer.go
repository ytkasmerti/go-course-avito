//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripevents

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/ytkasmerti/go-course-avito/internal/model"
)

const (
	eventTripCompleted = "trip.completed"
	resultOK           = "ok"
	resultError        = "error"
)

type publisher interface {
	Publish(ctx context.Context, topic string, key, value []byte, headers map[string]string) error
}

type Producer struct {
	pub       publisher
	topic     string
	published metric.Int64Counter
}

func New(pub publisher, topic string) (*Producer, error) {
	published, err := otel.Meter("trip-service/events").Int64Counter("tripgo.events.published",
		metric.WithDescription("Published events, error means the event is lost"))
	if err != nil {
		return nil, fmt.Errorf("init events metrics: %w", err)
	}
	return &Producer{pub: pub, topic: topic, published: published}, nil
}

// Тело события по контракту, неизвестные поля потребитель игнорирует
type tripCompleted struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

// Публикует TripCompletedEvent, ключ trip_id, event_id один на событие и в заголовке, и в теле
func (p *Producer) PublishTripCompleted(ctx context.Context, t *model.Trip) error {
	now := time.Now()
	finishedAt := now
	if t.FinishedAt != nil {
		finishedAt = *t.FinishedAt
	}
	ev := tripCompleted{
		EventID:    uuid.New(),
		EventType:  eventTripCompleted,
		TripID:     t.ID,
		UserID:     t.UserID,
		DriverID:   t.DriverID,
		Price:      t.Price,
		StartedAt:  rfc3339(t.StartedAt),
		FinishedAt: rfc3339(finishedAt),
		OccurredAt: rfc3339(now),
	}
	body, err := json.Marshal(ev)
	if err != nil {
		p.count(ctx, resultError)
		return fmt.Errorf("marshal trip completed event: %w", err)
	}
	err = p.pub.Publish(ctx, p.topic, []byte(t.ID.String()), body, map[string]string{
		"event_type":   eventTripCompleted,
		"event_id":     ev.EventID.String(),
		"content-type": "application/json",
	})
	if err != nil {
		p.count(ctx, resultError)
		return fmt.Errorf("publish trip completed event: %w", err)
	}
	p.count(ctx, resultOK)
	return nil
}

func (p *Producer) count(ctx context.Context, result string) {
	p.published.Add(ctx, 1, metric.WithAttributes(
		attribute.String("event_type", eventTripCompleted),
		attribute.String("result", result),
	))
}

// Время в UTC без долей секунды, как в примере контракта
func rfc3339(t time.Time) time.Time { return t.UTC().Truncate(time.Second) }

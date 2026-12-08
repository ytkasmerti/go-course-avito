//go:build integration

package tripcommands_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ytkasmerti/go-course-avito/internal/consumer/tripcommands"
	"github.com/ytkasmerti/go-course-avito/internal/infra/kafka"
	"github.com/ytkasmerti/go-course-avito/internal/infra/postgres/transaction"
	"github.com/ytkasmerti/go-course-avito/internal/infra/telemetry"
	repoTrip "github.com/ytkasmerti/go-course-avito/internal/repository/trip"
	createUC "github.com/ytkasmerti/go-course-avito/internal/usecase/trip/create"
)

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// Читает DLQ без группы с начала и ждет сообщение с нужным ключом, чужие сообщения пропускает
func waitDLQ(t *testing.T, brokers []string, key string) *kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(dlqTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	t.Cleanup(cl.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for {
		fetches := cl.PollFetches(ctx)
		require.NoError(t, ctx.Err(), "сообщение не дошло до DLQ")
		var found *kgo.Record
		fetches.EachRecord(func(r *kgo.Record) {
			if string(r.Key) == key {
				found = r
			}
		})
		if found != nil {
			return found
		}
	}
}

// Проверяет путь целиком на реальных брокере и БД - команда создает поездку, повтор не создает вторую
// битое сообщение уезжает в DLQ с заголовками, после него партиция не заблокирована
func TestConsumer_Integration(t *testing.T) {
	brokersEnv, dsn := os.Getenv("BROKER_BROKERS"), os.Getenv("DATABASE_URL")
	if brokersEnv == "" || dsn == "" {
		t.Skip("BROKER_BROKERS or DATABASE_URL not set")
	}
	brokers := strings.Split(brokersEnv, ",")
	ctx := context.Background()
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))

	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	repo := repoTrip.New(pool, 3*time.Second)
	tx := transaction.New(pool, 3*time.Second)
	metrics, err := telemetry.NewBusinessMetrics()
	require.NoError(t, err)
	producer, err := kafka.NewProducer(brokers, 5*time.Second)
	require.NoError(t, err)
	t.Cleanup(producer.Close)
	handler, err := tripcommands.New(createUC.New(repo, tx, metrics, log), repo, tx, producer, dlqTopic, log)
	require.NoError(t, err)

	driver, cmdID, cmdID2 := uuid.New(), uuid.New(), uuid.New()
	t.Cleanup(func() { _, _ = pool.Exec(ctx, "DELETE FROM trips WHERE driver_id = $1", driver) })

	// старые и чужие сообщения топика пропускаем, обрабатываем только ключ этого теста
	only := func(ctx context.Context, m kafka.Message) error {
		if string(m.Key) != driver.String() {
			return nil
		}
		return handler.Handle(ctx, m)
	}
	consumer, err := kafka.NewConsumer(brokers, "it-"+uuid.NewString(), commandsTopic, log)
	require.NoError(t, err)
	consumer.Start(ctx, only)
	t.Cleanup(func() { require.NoError(t, consumer.Shutdown(context.Background())) })

	publish := func(value string) {
		t.Helper()
		require.NoError(t, producer.Publish(ctx, commandsTopic, []byte(driver.String()), []byte(value),
			map[string]string{"content-type": "application/json"}))
	}
	count := func(query string, arg uuid.UUID) (int, error) {
		var n int
		err := pool.QueryRow(ctx, query, arg).Scan(&n)
		return n, err
	}
	command := func(id uuid.UUID) string {
		return fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,`+
			`"start_point":{"latitude":59.9398,"longitude":30.3146},"end_point":{"latitude":59.929,"longitude":30.3626},`+
			`"price":1450,"issued_at":"2026-08-24T12:00:00Z"}`, id, uuid.New(), driver)
	}
	const tripsOfDriver = "SELECT count(*) FROM trips WHERE driver_id = $1"

	// валидная команда создает поездку и запись в inbox
	publish(command(cmdID))
	require.Eventually(t, func() bool {
		n, err := count(tripsOfDriver, driver)
		return err == nil && n == 1
	}, 60*time.Second, 200*time.Millisecond)
	n, err := count("SELECT count(*) FROM processed_commands WHERE command_id = $1", cmdID)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	// повтор того же command_id, затем битое сообщение: один ключ - одна партиция, порядок сохраняется
	publish(command(cmdID))
	publish(`{not json`)
	rec := waitDLQ(t, brokers, driver.String())
	require.Equal(t, "invalid_json", header(rec, "dlq.reason"))
	require.Equal(t, commandsTopic, header(rec, "dlq.original_topic"))
	require.NotEmpty(t, header(rec, "dlq.original_offset"))
	require.NotEmpty(t, header(rec, "dlq.error"))
	require.Equal(t, `{not json`, string(rec.Value))
	// к моменту когда битое сообщение дошло до DLQ, повтор уже обработан, второй поездки нет
	n, err = count(tripsOfDriver, driver)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	// после битого сообщения партиция не заблокирована, завершаем первую поездку и принимаем новую команду
	_, err = pool.Exec(ctx, "UPDATE trips SET status = 'completed', finished_at = now() WHERE driver_id = $1", driver)
	require.NoError(t, err)
	publish(command(cmdID2))
	require.Eventually(t, func() bool {
		n, err := count(tripsOfDriver, driver)
		return err == nil && n == 2
	}, 60*time.Second, 200*time.Millisecond)
}

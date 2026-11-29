package positions

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/ytkasmerti/go-course-avito/internal/model"
)

type noStaleTrips struct{}

func (noStaleTrips) ListStale(context.Context, time.Duration, *model.StaleCursor, int) ([]model.StaleTrip, error) {
	return nil, nil
}

type countingPush struct{ calls int }

func (p *countingPush) RequestPosition(context.Context, uuid.UUID, uuid.UUID) error {
	p.calls++
	return nil
}

// Проверяет, что Cancel снимает и задачу, которую воркер уже вынул, повторная постановка не оживляет старый пуш
func TestCancelAfterWorkerTookTask(t *testing.T) {
	push := &countingPush{}
	c, err := New(Config{
		CheckInterval: time.Hour, StaleAfter: time.Minute,
		Workers: 1, QueueSize: 2, PushTimeout: time.Second, BatchSize: 100,
	}, noStaleTrips{}, push, slog.New(slog.NewJSONHandler(io.Discard, nil)), nil)
	require.NoError(t, err)
	ctx := context.Background()
	a := model.StaleTrip{ID: uuid.New(), DriverID: uuid.New(), LastAt: time.Now()}

	require.Equal(t, resultQueued, c.enqueue(ctx, task{trip: a}))
	old, ok := c.next(ctx) // воркер вынул задачу, но до проверки отметки не дошел
	require.True(t, ok)
	c.Cancel(a.ID)                                                // пришла координата
	require.Equal(t, resultQueued, c.enqueue(ctx, task{trip: a})) // следующий тик поставил поездку снова

	c.process(ctx, old)
	// на старом коде отметка восстановилась бы повторной постановкой и пуш ушел бы от старой задачи
	require.Zero(t, push.calls, "старая задача не должна уйти в Push Service")

	fresh, ok := c.next(ctx)
	require.True(t, ok)
	c.process(ctx, fresh)
	require.Equal(t, 1, push.calls)
}

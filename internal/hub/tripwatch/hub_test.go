package tripwatch_test

import (
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/ytkasmerti/go-course-avito/internal/hub/tripwatch"
	"github.com/ytkasmerti/go-course-avito/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func pos(id int64) model.Position { return model.Position{ID: id} }

func subscribe(t *testing.T, h *tripwatch.Hub, id uuid.UUID) *tripwatch.Subscription {
	t.Helper()
	s, err := h.Subscribe(id)
	require.NoError(t, err)
	return s
}

// Проверяет рассылку, точку получают все подписчики поездки, подписчики другой поездки нет
func TestHub_FanOutToAllSubscribersOfTrip(t *testing.T) {
	h := tripwatch.New(4)
	id := uuid.New()
	a, b, other := subscribe(t, h, id), subscribe(t, h, id), subscribe(t, h, uuid.New())

	h.Publish(id, pos(1))
	require.Equal(t, int64(1), (<-a.C).ID)
	require.Equal(t, int64(1), (<-b.C).ID)
	require.Empty(t, other.C)
}

// Проверяет медленного подписчика, его буфер переполняется - он отключается, остальные не страдают
func TestHub_SlowSubscriberDroppedOthersUnaffected(t *testing.T) {
	h := tripwatch.New(2)
	id := uuid.New()
	slow, fast := subscribe(t, h, id), subscribe(t, h, id)

	for i := int64(1); i <= 3; i++ {
		h.Publish(id, pos(i)) // не блокируется даже когда медленный не читает
		require.Equal(t, i, (<-fast.C).ID)
	}
	// медленный получил две точки из буфера, третья его переполнила
	require.Equal(t, int64(1), (<-slow.C).ID)
	require.Equal(t, int64(2), (<-slow.C).ID)
	_, open := <-slow.C
	require.False(t, open)
	require.ErrorIs(t, slow.Err(), tripwatch.ErrSlowConsumer)
	// Done закрылся сразу при переполнении, а не когда буфер дочитан
	select {
	case <-slow.Done():
	default:
		t.Fatal("Done не закрыт после отключения")
	}
	require.Equal(t, 1, h.Subscribers(id)) // быстрый остался
}

// Проверяет завершение поездки, каналы подписчиков закрываются без ошибки
func TestHub_CloseTrip(t *testing.T) {
	h := tripwatch.New(1)
	id := uuid.New()
	s := subscribe(t, h, id)

	h.CloseTrip(id)
	_, open := <-s.C
	require.False(t, open)
	require.NoError(t, s.Err())
	require.Zero(t, h.Subscribers(id))
}

// Проверяет остановку - все потоки закрываются с ErrHubClosed, новые подписки отклоняются
func TestHub_Close(t *testing.T) {
	h := tripwatch.New(1)
	s := subscribe(t, h, uuid.New())

	h.Close()
	_, open := <-s.C
	require.False(t, open)
	require.ErrorIs(t, s.Err(), tripwatch.ErrHubClosed)
	_, err := h.Subscribe(uuid.New())
	require.ErrorIs(t, err, tripwatch.ErrHubClosed)
}

// Проверяет отписку клиента - повторный Close безопасен, подписчика больше нет
func TestHub_SubscriptionClose(t *testing.T) {
	h := tripwatch.New(1)
	id := uuid.New()
	s := subscribe(t, h, id)

	s.Close()
	s.Close()
	require.Zero(t, h.Subscribers(id))
}

// Проверяет конкурентное использование под -race: публикация, подписка и отписка не паникуют
func TestHub_ConcurrentUse(t *testing.T) {
	h := tripwatch.New(4)
	id := uuid.New()
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := range 200 {
				h.Publish(id, pos(int64(i)))
			}
		}()
		go func() {
			defer wg.Done()
			for range 50 {
				s, err := h.Subscribe(id)
				if err != nil {
					return
				}
				s.Close()
			}
		}()
	}
	wg.Wait()
	h.CloseTrip(id)
	require.Zero(t, h.Subscribers(id))
}

// Проверяет что Done закрывается в момент отключения, а не после чтения накопленного буфера
func TestHub_DoneClosedBeforeBufferIsRead(t *testing.T) {
	h := tripwatch.New(2)
	id := uuid.New()
	s := subscribe(t, h, id)
	h.Publish(id, pos(1))
	h.Publish(id, pos(2))
	h.Publish(id, pos(3)) // переполнение

	select {
	case <-s.Done():
	default:
		t.Fatal("Done не закрыт")
	}
	require.ErrorIs(t, s.Err(), tripwatch.ErrSlowConsumer)
	require.Len(t, s.C, 2) // накопленное при этом еще не прочитано
}

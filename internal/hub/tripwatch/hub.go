package tripwatch

import (
	"errors"
	"sync"

	"github.com/google/uuid"

	"github.com/ytkasmerti/go-course-avito/internal/model"
)

var (
	ErrSlowConsumer = errors.New("subscriber is too slow")
	ErrHubClosed    = errors.New("hub is closed")
)

// Подписка на координаты одной поездки, канал C закрывается при завершении поездки, отписке или остановке
type Subscription struct {
	C    <-chan model.Position
	ch   chan model.Position
	done chan struct{}
	hub  *Hub
	trip uuid.UUID
	err  error // причина закрытия, пишется под мьютексом хаба до close(ch)
}

// Закрывается в момент отключения подписчика, раньше, чем читатель разберет накопленный буфер
// Нужен чтобы закрыть RPC, даже когда читатель застрял в Send
func (s *Subscription) Done() <-chan struct{} { return s.done }

// Причина закрытия канала, nil когда поездка завершена штатно
func (s *Subscription) Err() error {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	return s.err
}

// Отписывает подписчика, повторный вызов безопасен
func (s *Subscription) Close() { s.hub.drop(s, nil) }

// Хаб рассылает координаты подписчикам, у каждого свой буфер
// Отправка и закрытие каналов идут только под мьютексом, поэтому отправки в закрытый канал не бывает
type Hub struct {
	bufSize int
	mu      sync.Mutex
	closed  bool
	subs    map[uuid.UUID]map[*Subscription]struct{}
}

func New(bufSize int) *Hub {
	return &Hub{bufSize: bufSize, subs: make(map[uuid.UUID]map[*Subscription]struct{})}
}

func (h *Hub) Subscribe(tripID uuid.UUID) (*Subscription, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, ErrHubClosed
	}
	ch := make(chan model.Position, h.bufSize)
	s := &Subscription{C: ch, ch: ch, done: make(chan struct{}), hub: h, trip: tripID}
	if h.subs[tripID] == nil {
		h.subs[tripID] = make(map[*Subscription]struct{})
	}
	h.subs[tripID][s] = struct{}{}
	return s, nil
}

// Не блокируется, подписчик с полным буфером отключается, остальные получают точку как обычно
func (h *Hub) Publish(tripID uuid.UUID, p model.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs[tripID] {
		select {
		case s.ch <- p:
		default:
			h.dropLocked(s, ErrSlowConsumer)
		}
	}
}

// Поездка завершена, потоки ее подписчиков закрываются без ошибки
func (h *Hub) CloseTrip(tripID uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs[tripID] {
		h.dropLocked(s, nil)
	}
}

// Остановка сервиса закрывает все потоки и не принимает новые подписки
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for _, set := range h.subs {
		for s := range set {
			h.dropLocked(s, ErrHubClosed)
		}
	}
}

// Число подписчиков поездки
func (h *Hub) Subscribers(tripID uuid.UUID) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs[tripID])
}

func (h *Hub) drop(s *Subscription, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.dropLocked(s, err)
}

func (h *Hub) dropLocked(s *Subscription, err error) {
	set := h.subs[s.trip]
	if _, ok := set[s]; !ok {
		return // уже закрыт
	}
	delete(set, s)
	if len(set) == 0 {
		delete(h.subs, s.trip)
	}
	s.err = err
	close(s.ch)
	close(s.done)
}

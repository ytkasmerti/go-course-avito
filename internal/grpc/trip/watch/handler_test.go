package watch_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/ytkasmerti/go-course-avito/internal/domain/trip"
	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/trip/watch"
	"github.com/ytkasmerti/go-course-avito/internal/hub/tripwatch"
	"github.com/ytkasmerti/go-course-avito/internal/model"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// Поток клиента, контекст и Send подменяются тестом
type fakeStream struct {
	grpc.ServerStream
	ctx  context.Context
	send func(*tripv1.Position) error
}

func (f *fakeStream) Context() context.Context      { return f.ctx }
func (f *fakeStream) Send(p *tripv1.Position) error { return f.send(p) }

type fixture struct {
	h   *watch.Handler
	uc  *MockgetUsecase
	hub *tripwatch.Hub
}

func newFixture(t *testing.T, bufSize int) *fixture {
	t.Helper()
	uc := NewMockgetUsecase(gomock.NewController(t))
	hub := tripwatch.New(bufSize)
	return &fixture{h: watch.New(uc, hub, slog.New(slog.NewJSONHandler(io.Discard, nil))), uc: uc, hub: hub}
}

func request(id uuid.UUID) *tripv1.WatchTripPositionsRequest {
	return &tripv1.WatchTripPositionsRequest{TripId: id.String()}
}

func activeTrip(id uuid.UUID) *model.Trip {
	return &model.Trip{ID: id, Status: string(domaintrip.StatusActive)}
}

// Запускает Handle в горутине и ждет пока в хабе станет нужное число подписчиков
func (f *fixture) run(t *testing.T, ctx context.Context, id uuid.UUID, wantSubs int, send func(*tripv1.Position) error) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f.h.Handle(request(id), &fakeStream{ctx: ctx, send: send}) }()
	require.Eventually(t, func() bool { return f.hub.Subscribers(id) == wantSubs }, 5*time.Second, 5*time.Millisecond)
	return done
}

// Проверяет подписку - точки доходят по порядку, при завершении поездки поток закрывается без ошибки
func TestHandler_DeliversPositionsAndClosesOnFinish(t *testing.T) {
	f := newFixture(t, 8)
	id := uuid.New()
	f.uc.EXPECT().Do(gomock.Any(), id).Return(activeTrip(id), nil)
	sent := make(chan int64, 2)
	done := f.run(t, context.Background(), id, 1, func(p *tripv1.Position) error { sent <- p.GetId(); return nil })

	f.hub.Publish(id, model.Position{ID: 1, TripID: id})
	f.hub.Publish(id, model.Position{ID: 2, TripID: id})
	require.Equal(t, int64(1), <-sent)
	require.Equal(t, int64(2), <-sent)

	f.hub.CloseTrip(id)
	require.NoError(t, <-done)
	require.Zero(t, f.hub.Subscribers(id))
}

// Проверяет что координату получают все подписчики одной поездки
func TestHandler_AllSubscribersReceive(t *testing.T) {
	f := newFixture(t, 8)
	id := uuid.New()
	f.uc.EXPECT().Do(gomock.Any(), id).Return(activeTrip(id), nil).Times(2)
	sentA, sentB := make(chan int64, 1), make(chan int64, 1)
	doneA := f.run(t, context.Background(), id, 1, func(p *tripv1.Position) error { sentA <- p.GetId(); return nil })
	doneB := f.run(t, context.Background(), id, 2, func(p *tripv1.Position) error { sentB <- p.GetId(); return nil })

	f.hub.Publish(id, model.Position{ID: 7, TripID: id})
	require.Equal(t, int64(7), <-sentA)
	require.Equal(t, int64(7), <-sentB)

	f.hub.CloseTrip(id)
	require.NoError(t, <-doneA)
	require.NoError(t, <-doneB)
}

// Проверяет ошибки подписки - подписка снимается, поток не висит
func TestHandler_Errors(t *testing.T) {
	tests := []struct {
		name string
		trip *model.Trip
		err  error
		want codes.Code
	}{
		{"not found", nil, domaintrip.ErrTripNotFound, codes.NotFound},
		{"completed", &model.Trip{Status: string(domaintrip.StatusCompleted)}, nil, codes.FailedPrecondition},
		{"internal", nil, errors.New("db down"), codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, 1)
			id := uuid.New()
			f.uc.EXPECT().Do(gomock.Any(), id).Return(tt.trip, tt.err)

			err := f.h.Handle(request(id), &fakeStream{ctx: context.Background()})
			require.Equal(t, tt.want, status.Code(err))
			require.Zero(t, f.hub.Subscribers(id))
		})
	}
}

// Проверяет невалидный trip_id - подписки и обращения к usecase нет
func TestHandler_InvalidID(t *testing.T) {
	f := newFixture(t, 1)
	err := f.h.Handle(&tripv1.WatchTripPositionsRequest{TripId: "x"}, &fakeStream{ctx: context.Background()})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

// Проверяет отвал клиента-  Handle возвращается, подписка снимается
func TestHandler_ClientDisconnect(t *testing.T) {
	f := newFixture(t, 1)
	id := uuid.New()
	f.uc.EXPECT().Do(gomock.Any(), id).Return(activeTrip(id), nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := f.run(t, ctx, id, 1, func(*tripv1.Position) error { return nil })

	cancel()
	require.Equal(t, codes.Canceled, status.Code(<-done))
	require.Zero(t, f.hub.Subscribers(id))
}

// Проверяет остановку сервиса, открытый поток закрывается с Unavailable, новые подписки отклоняются
func TestHandler_HubClose(t *testing.T) {
	f := newFixture(t, 1)
	id := uuid.New()
	f.uc.EXPECT().Do(gomock.Any(), id).Return(activeTrip(id), nil)
	done := f.run(t, context.Background(), id, 1, func(*tripv1.Position) error { return nil })

	f.hub.Close()
	require.Equal(t, codes.Unavailable, status.Code(<-done))
	err := f.h.Handle(request(id), &fakeStream{ctx: context.Background()})
	require.Equal(t, codes.Unavailable, status.Code(err))
}

// Проверяет медленного клиента - Send застрял, буфер переполнился, подписчик отключен без блокировки публикации
func TestHandler_SlowClientIsDropped(t *testing.T) {
	f := newFixture(t, 1)
	id := uuid.New()
	f.uc.EXPECT().Do(gomock.Any(), id).Return(activeTrip(id), nil)
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var sent []int64 // пишет только обработчик, читаем после его завершения
	done := f.run(t, context.Background(), id, 1, func(p *tripv1.Position) error {
		once.Do(func() {
			close(started)
			<-release // клиент не читает - Send застрял
		})
		sent = append(sent, p.GetId())
		return nil
	})

	f.hub.Publish(id, model.Position{ID: 1})
	<-started                                // обработчик забрал первую точку и застрял в Send
	f.hub.Publish(id, model.Position{ID: 2}) // лежит в буфере
	f.hub.Publish(id, model.Position{ID: 3}) // буфер полный, подписчик отключается
	close(release)

	require.Equal(t, codes.ResourceExhausted, status.Code(<-done))
	require.Equal(t, []int64{1, 2}, sent)
	require.Zero(t, f.hub.Subscribers(id))
}

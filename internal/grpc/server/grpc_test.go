package server_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/server"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type env struct {
	client tripv1.TripServiceClient
	conn   *grpc.ClientConn
	get    *MockgetHandler
	g      *server.GRPC
	watch  *MockwatchHandler
}

// Поднимает настоящий grpc.Server с interceptor, health и reflection на bufconn, обработчики подменены моками
func newEnv(t *testing.T) *env {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &env{get: NewMockgetHandler(ctrl), watch: NewMockwatchHandler(ctrl)}
	srv := server.New(NewMockcreateHandler(ctrl), e.get, NewMockfinishHandler(ctrl),
		NewMockaddPositionHandler(ctrl), NewMocklistPositionsHandler(ctrl), e.watch)
	g, err := server.NewGRPC(slog.New(slog.NewJSONHandler(io.Discard, nil)), srv)
	require.NoError(t, err)
	e.g = g

	lis := bufconn.Listen(1 << 20)
	serveErr := make(chan error, 1)
	go func() { serveErr <- g.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	e.conn = conn
	e.client = tripv1.NewTripServiceClient(conn)
	t.Cleanup(func() {
		_ = conn.Close()
		_ = g.Shutdown(context.Background()) // повторная остановка безопасна
		require.NoError(t, <-serveErr)
	})
	return e
}

// Проверяет, что вызов доходит до обработчика через всю цепочку interceptor
func TestGRPC_CallsHandler(t *testing.T) {
	e := newEnv(t)
	id := uuid.NewString()
	e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).Return(&tripv1.Trip{Id: id}, nil)
	got, err := e.client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: id})
	require.NoError(t, err)
	require.Equal(t, id, got.GetId())
}

// Проверяет, что статус обработчика доходит до клиента без изменений
func TestGRPC_PropagatesStatus(t *testing.T) {
	e := newEnv(t)
	e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.NotFound, "trip not found"))
	_, err := e.client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: uuid.NewString()})
	require.Equal(t, codes.NotFound, status.Code(err))
}

// Проверяет, что паника в обработчике не роняет сервер, клиент получает Internal, следующий вызов проходит
func TestGRPC_RecoversPanic(t *testing.T) {
	e := newEnv(t)
	gomock.InOrder(
		e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error) { panic("boom") }),
		e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).Return(&tripv1.Trip{Id: "ok"}, nil),
	)
	_, err := e.client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: uuid.NewString()})
	require.Equal(t, codes.Internal, status.Code(err))
	got, err := e.client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: uuid.NewString()})
	require.NoError(t, err)
	require.Equal(t, "ok", got.GetId())
}

// Проверяет общий статус helth и статус TripService
func TestGRPC_Health(t *testing.T) {
	e := newEnv(t)
	h := healthpb.NewHealthClient(e.conn)
	for _, name := range []string{"", tripv1.TripService_ServiceDesc.ServiceName} {
		resp, err := h.Check(context.Background(), &healthpb.HealthCheckRequest{Service: name})
		require.NoError(t, err)
		require.Equal(t, healthpb.HealthCheckResponse_SERVING, resp.GetStatus())
	}
}

// Проверяет, что Shutdown дожидается текущего вызова и переводит health в NOT_SERVING
func TestGRPC_ShutdownWaitsForInflightCall(t *testing.T) {
	e := newEnv(t)
	started, release := make(chan struct{}), make(chan struct{})
	e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error) {
			close(started)
			<-release
			return &tripv1.Trip{Id: "done"}, nil
		})
	callErr := make(chan error, 1)
	go func() {
		got, err := e.client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: uuid.NewString()})
		if err == nil && got.GetId() != "done" {
			err = errors.New("unexpected response")
		}
		callErr <- err
	}()
	<-started

	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- e.g.Shutdown(context.Background()) }()
	// health становится NOT_SERVING, как только Shutdown начался
	h := healthpb.NewHealthClient(e.conn)
	require.Eventually(t, func() bool {
		resp, err := h.Check(context.Background(), &healthpb.HealthCheckRequest{})
		return err != nil || resp.GetStatus() == healthpb.HealthCheckResponse_NOT_SERVING
	}, 5*time.Second, 5*time.Millisecond)
	select {
	case err := <-shutdownErr:
		t.Fatalf("Shutdown завершился до окончания текущего вызова: %v", err)
	default:
	}
	close(release)
	require.NoError(t, <-callErr)
	require.NoError(t, <-shutdownErr)
}

// Проверяет принудительную остановку, по истечении бюджета вызов рвется, Shutdown возвращает ошибку
func TestGRPC_ShutdownForcedByDeadline(t *testing.T) {
	e := newEnv(t)
	started, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(release) })
	e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *tripv1.GetTripRequest) (*tripv1.Trip, error) {
			close(started)
			<-release
			return nil, nil
		})
	callErr := make(chan error, 1)
	go func() {
		_, err := e.client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: uuid.NewString()})
		callErr <- err
	}()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, e.g.Shutdown(ctx), context.DeadlineExceeded)
	require.Equal(t, codes.Unavailable, status.Code(<-callErr))
}

// Проверяет server-streaming через всю цепочку, клиент получает точки, затем конец потока
func TestGRPC_ServerStreaming(t *testing.T) {
	e := newEnv(t)
	e.watch.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ *tripv1.WatchTripPositionsRequest, s grpc.ServerStreamingServer[tripv1.Position]) error {
			for i := int64(1); i <= 2; i++ {
				if err := s.Send(&tripv1.Position{Id: i}); err != nil {
					return err
				}
			}
			return nil
		})
	stream, err := e.client.WatchTripPositions(context.Background(), &tripv1.WatchTripPositionsRequest{TripId: uuid.NewString()})
	require.NoError(t, err)
	for want := int64(1); want <= 2; want++ {
		p, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, want, p.GetId())
	}
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}

// Проверяет что паника в потоковом обработчике не роняет сервер - клиент получает Internal, следующий вызов проходит
func TestGRPC_StreamRecoversPanic(t *testing.T) {
	e := newEnv(t)
	e.watch.EXPECT().Handle(gomock.Any(), gomock.Any()).DoAndReturn(
		func(*tripv1.WatchTripPositionsRequest, grpc.ServerStreamingServer[tripv1.Position]) error {
			panic("boom")
		})
	e.get.EXPECT().Handle(gomock.Any(), gomock.Any()).Return(&tripv1.Trip{Id: "ok"}, nil)

	stream, err := e.client.WatchTripPositions(context.Background(), &tripv1.WatchTripPositionsRequest{TripId: uuid.NewString()})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.Equal(t, codes.Internal, status.Code(err))

	got, err := e.client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: uuid.NewString()})
	require.NoError(t, err)
	require.Equal(t, "ok", got.GetId())
}

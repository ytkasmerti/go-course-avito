//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package server

import (
	"context"

	"google.golang.org/grpc"

	tripv1 "github.com/ytkasmerti/go-course-avito/internal/generated/trip/v1"
)

type (
	createHandler interface {
		Handle(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error)
	}
	getHandler interface {
		Handle(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error)
	}
	finishHandler interface {
		Handle(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error)
	}
	addPositionHandler interface {
		Handle(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error)
	}
	listPositionsHandler interface {
		Handle(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error)
	}
	watchHandler interface {
		Handle(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error
	}
)

// Реализует tripv1.TripServiceServer, вся логика в обработчиках и usecase
type Server struct {
	tripv1.UnimplementedTripServiceServer
	create        createHandler
	get           getHandler
	finish        finishHandler
	addPosition   addPositionHandler
	listPositions listPositionsHandler
	watch         watchHandler
}

var _ tripv1.TripServiceServer = (*Server)(nil)

func New(create createHandler, get getHandler, finish finishHandler, addPosition addPositionHandler, listPositions listPositionsHandler, watch watchHandler) *Server {
	return &Server{create: create, get: get, finish: finish, addPosition: addPosition, listPositions: listPositions, watch: watch}
}

func (s *Server) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	return s.create.Handle(ctx, req)
}

func (s *Server) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	return s.get.Handle(ctx, req)
}

func (s *Server) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	return s.finish.Handle(ctx, req)
}

func (s *Server) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	return s.addPosition.Handle(ctx, req)
}

func (s *Server) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	return s.listPositions.Handle(ctx, req)
}

func (s *Server) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	return s.watch.Handle(req, stream)
}

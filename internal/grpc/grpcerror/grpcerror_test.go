package grpcerror_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domaintrip "github.com/ytkasmerti/go-course-avito/internal/domain/trip"
	"github.com/ytkasmerti/go-course-avito/internal/grpc/grpcerror"
)

// Проверяет таблицу маппинга из п. 4.1 и то, что причина INTERNAL пишется в лог, но не уходит клиенту
func TestErr_MapsDomainErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"validation", &domaintrip.ValidationError{Field: "price", Message: "must be >= 0"}, codes.InvalidArgument},
		{"wrapped validation", fmt.Errorf("create: %w", &domaintrip.ValidationError{Field: "x", Message: "y"}), codes.InvalidArgument},
		{"not found", domaintrip.ErrTripNotFound, codes.NotFound},
		{"completed", domaintrip.ErrTripCompleted, codes.FailedPrecondition},
		{"driver busy", domaintrip.ErrDriverBusy, codes.AlreadyExists},
		{"other", errors.New("db down"), codes.Internal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			err := grpcerror.Err(context.Background(), slog.New(slog.NewJSONHandler(&logs, nil)), tt.err)
			require.Equal(t, tt.want, status.Code(err))
			if tt.want == codes.Internal {
				require.Contains(t, logs.String(), "db down")
				require.NotContains(t, status.Convert(err).Message(), "db down")
				return
			}
			require.Empty(t, logs.String())
		})
	}
}

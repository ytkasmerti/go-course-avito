package telemetry_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ytkasmerti/go-course-avito/internal/infra/telemetry"
)

// Проверяет разбор полного имени gRPC-метода, в том числе без слеша
func TestSplitRPCMethod(t *testing.T) {
	tests := []struct{ full, service, method string }{
		{"/tripgo.trip.v1.TripService/GetTrip", "tripgo.trip.v1.TripService", "GetTrip"},
		{"tripgo.push.v1.PushService/SendPush", "tripgo.push.v1.PushService", "SendPush"},
		{"/weird", "", "weird"},
	}
	for _, tt := range tests {
		service, method := telemetry.SplitRPCMethod(tt.full)
		require.Equal(t, tt.service, service)
		require.Equal(t, tt.method, method)
	}
}

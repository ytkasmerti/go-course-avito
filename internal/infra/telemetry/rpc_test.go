package telemetry_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"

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

// Проверяет, что контекст трассировки проходит через метаданные туда и обратно
func TestMetadataCarrier_RoundTrip(t *testing.T) {
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled, Remote: true,
	})
	md := metadata.MD{}
	prop := propagation.TraceContext{}
	prop.Inject(trace.ContextWithSpanContext(context.Background(), sc), telemetry.MetadataCarrier(md))

	got := trace.SpanContextFromContext(prop.Extract(context.Background(), telemetry.MetadataCarrier(md)))
	require.Equal(t, sc.TraceID(), got.TraceID())
	require.Equal(t, sc.SpanID(), got.SpanID())
}

package telemetry

import (
	"strings"

	"google.golang.org/grpc/metadata"
)

// Разбирает полное имя gRPC-метода /pkg.Service/Method на сервис и метод для атрибутов rpc.service и rpc.method
func SplitRPCMethod(full string) (service, method string) {
	full = strings.TrimPrefix(full, "/")
	service, method, found := strings.Cut(full, "/")
	if !found {
		return "", full
	}
	return service, method
}

// Адаптер gRPC-метаданных под propagation.TextMapCarrier, ключи в метаданных всегда в нижнем регистре
type MetadataCarrier metadata.MD

func (c MetadataCarrier) Get(key string) string {
	if v := metadata.MD(c).Get(key); len(v) > 0 {
		return v[0]
	}
	return ""
}

func (c MetadataCarrier) Set(key, value string) { metadata.MD(c).Set(key, value) }

func (c MetadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

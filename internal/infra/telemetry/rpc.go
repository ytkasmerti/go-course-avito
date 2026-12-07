package telemetry

import "strings"

// Разбирает полное имя gRPC-метода /pkg.Service/Method на сервис и метод для атрибутов rpc.service и rpc.method
func SplitRPCMethod(full string) (service, method string) {
	full = strings.TrimPrefix(full, "/")
	service, method, found := strings.Cut(full, "/")
	if !found {
		return "", full
	}
	return service, method
}

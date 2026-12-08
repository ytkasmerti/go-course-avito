.PHONY: generate migrate run test test-integration lint

generate:
	go tool oapi-codegen \
		-generate types,chi-server \
		-package api \
		-o internal/generated/api.gen.go \
		contracts/openapi/trip-service.openapi.yaml
	protoc \
		--plugin=protoc-gen-go="$$(go tool -n protoc-gen-go)" \
		--plugin=protoc-gen-go-grpc="$$(go tool -n protoc-gen-go-grpc)" \
		--go_out=internal/generated --go_opt=paths=source_relative \
		--go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative \
		-I contracts/proto \
 		contracts/proto/trip/v1/trip_service.proto \
		contracts/proto/push/v1/push.proto
	go generate ./...

migrate:
	go tool goose -dir migrations postgres "$(DATABASE_URL)" up

run:
	go run ./cmd/trip-service

test:
	CGO_ENABLED=1 go test -race -count=1 -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -n 1

test-integration:
	CGO_ENABLED=1 go test -race -count=1 -tags=integration ./internal/repository/...
		CGO_ENABLED=1 go test -race -count=1 -tags=integration ./internal/repository/... ./internal/consumer/...

lint:
	go tool golangci-lint run
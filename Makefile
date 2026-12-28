.PHONY: build worker test race cover bench lint proto
build:
	go build -o bin/ ./cmd/...
worker:
	go build -o bin/ ./cmd/worker
test:
	go test -count=1 ./...
race: export CGO_ENABLED=1
race:
	go test -race -count=1 -cover ./...
cover:
	go test -count=1 -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out
bench:
	go test -bench=. -benchmem -benchtime=1s ./internal/circuitbreaker/... ./internal/router/... ./internal/cache/... ./internal/proxy/... ./internal/auth ./internal/ratelimit ./internal/ledger ./internal/queue ./internal/batch
proto:
	protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative api/proto/control/v1/control.proto
lint:
	go vet ./...
	golangci-lint run ./...

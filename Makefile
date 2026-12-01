.DEFAULT_GOAL := help
DAEMONS := ordersd inventoryd paymentd
export SAGA_KAFKA_BROKERS ?= localhost:19092
PG := postgres://saga:saga@localhost:5432

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

.PHONY: build
build: ## Build the three daemons into bin/
	@for d in $(DAEMONS); do go build -trimpath -o bin/$$d ./cmd/$$d || exit 1; done

.PHONY: run-orders
run-orders: ## Run ordersd locally on :8080 (needs `make up`)
	SAGA_DATABASE_URL=$(PG)/orders?sslmode=disable go run ./cmd/ordersd

.PHONY: run-inventory
run-inventory: ## Run inventoryd locally on :8081 (needs `make up`)
	SAGA_DATABASE_URL=$(PG)/inventory?sslmode=disable SAGA_INVENTORY_STOCK=TEA-1=100,CUP-9=50 go run ./cmd/inventoryd

.PHONY: run-payment
run-payment: ## Run paymentd locally on :8082 (needs `make up`)
	SAGA_DATABASE_URL=$(PG)/payment?sslmode=disable go run ./cmd/paymentd

.PHONY: test
test: ## Run unit tests with the race detector (PostgreSQL tests skip)
	go test -race -count=1 ./...

.PHONY: test-db
test-db: ## Run every test, including the PostgreSQL ones (needs `make up`)
	SAGA_TEST_DATABASE_URL=$(PG)/orders_test?sslmode=disable go test -race -count=1 ./...

.PHONY: cover
cover: ## Run tests and print total coverage
	go test -race -coverpkg=./internal/... -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -1

.PHONY: lint
lint: ## Run golangci-lint
	golangci-lint run

.PHONY: fmt
fmt: ## Format code
	gofmt -s -w .

.PHONY: up
up: ## Start local dependencies (PostgreSQL, Redpanda)
	docker compose up -d

.PHONY: down
down: ## Stop everything and drop the volumes
	docker compose --profile stack down -v

.PHONY: stack
stack: ## Run the whole stack in Docker: dependencies, the three daemons, Prometheus (:9090)
	docker compose --profile stack build ordersd
	docker compose --profile stack up -d --wait

.PHONY: smoke
smoke: ## Place orders against a running stack and check outcomes, metrics and Prometheus
	PROMETHEUS_URL=http://localhost:9090 sh scripts/smoke.sh

.PHONY: rules
rules: ## Check the Prometheus config and run the alert rule tests (needs promtool)
	promtool check config deploy/prometheus/prometheus.yml
	promtool test rules deploy/prometheus/alerts_test.yml

.PHONY: bench
bench: ## Run the in-memory benchmarks (saga, messages, metrics)
	go test -run '^$$' -bench . -benchmem ./internal/saga ./internal/message ./internal/metrics

.PHONY: bench-e2e
bench-e2e: ## Run the end-to-end benchmarks, both modes (needs `make up`)
	SAGA_TEST_DATABASE_URL=$(PG)/orders_test?sslmode=disable go test -run '^$$' -bench . -benchtime 500x ./internal/e2e

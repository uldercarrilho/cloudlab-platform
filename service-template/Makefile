APP_NAME := service-template
BIN_DIR := bin
BIN := $(BIN_DIR)/$(APP_NAME)
PKG := github.com/uldercarrilho/cloudlab/platform/service-template

# Build parameters (override as needed)
GOOS ?= $(shell go env GOOS)
GOARCH ?= $(shell go env GOARCH)
CGO_ENABLED ?= 0

# Docker/Compose parameters
DOCKER_CONTEXT ?= .
DOCKERFILE ?= deployments/docker/Dockerfile
IMAGE_NAME ?= $(APP_NAME):local
COMPOSE_FILE ?= docker-compose.yml

.PHONY: all deps build run test fmt fmt-check vet lint lint-install lint-upgrade coverage clean docker-build docker-run compose-up compose-down compose-logs proto-tools proto-gen graphql-tools graphql-gen help

all: build ## Default target: build the binary

deps: ## Tidy Go modules
	@echo "==> Tidy modules"
	go mod tidy

build: deps ## Build binary for $(GOOS)/$(GOARCH)
	@echo "==> Building $(APP_NAME) ($(GOOS)/$(GOARCH))"
	@mkdir -p $(BIN_DIR)
	CGO_ENABLED=$(CGO_ENABLED) GOOS=$(GOOS) GOARCH=$(GOARCH) go build -trimpath -ldflags="-s -w" -o $(BIN) ./cmd/server

run: build ## Run the application locally
	@echo "==> Running $(APP_NAME)"
	$(BIN)

test: ## Run all tests
	./scripts/test.sh

test-unit: ## Run unit tests only
	./scripts/test.sh -t unit

test-integration: ## Run integration tests only  
	./scripts/test.sh -t integration

test-contract: ## Run contract tests only
	./scripts/test.sh -t contract

test-performance: ## Run performance tests only
	./scripts/test.sh -t performance

test-benchmark: ## Run benchmark tests
	./scripts/test.sh -t benchmark

test-short: ## Run short tests only (unit + contract)
	./scripts/test.sh -s

test-ci: ## Run tests suitable for CI (with coverage and race detection)
	./scripts/test.sh -c -r

test-verbose: ## Run tests with verbose output
	./scripts/test.sh -v

# golangci-lint configuration
GOLANGCI_LINT_VERSION ?= v2.4.0
GOLANGCI_LINT := $(BIN_DIR)/golangci-lint
LINT_TIMEOUT ?= 5m

$(GOLANGCI_LINT):
	@echo "==> Installing golangci-lint $(GOLANGCI_LINT_VERSION)"
	@mkdir -p $(BIN_DIR)
	@curl -sSfL https://raw.githubusercontent.com/golangci/golangci-lint/master/install.sh | sh -s -- -b $(BIN_DIR) $(GOLANGCI_LINT_VERSION)

fmt: ## Format code with gofmt
	go fmt ./...

fmt-check: ## Verify formatting (fails if files need formatting)
	@diff=$$(gofmt -l .); \
	if [ -n "$$diff" ]; then \
		echo "Files not formatted:"; echo "$$diff"; exit 1; \
	else \
		echo "All files are properly formatted"; \
	fi

vet: ## Run go vet static analysis
	go vet ./...

lint-install: $(GOLANGCI_LINT) ## Install golangci-lint v2.4.0

lint-upgrade: ## Force re-install golangci-lint v2.4.0
	rm -f $(GOLANGCI_LINT)
	$(MAKE) lint-install

lint: $(GOLANGCI_LINT) ## Run golangci-lint (v2.4.0)
	$(GOLANGCI_LINT) run --timeout=$(LINT_TIMEOUT) ./...

coverage: ## Run tests with coverage and generate HTML report
	@echo "==> Running tests with coverage"
	go test -covermode=atomic -coverprofile=coverage.out ./...
	@echo "==> Generating coverage report at coverage.html"
	go tool cover -html=coverage.out -o coverage.html

clean: ## Remove build and coverage artifacts
	rm -rf $(BIN_DIR) coverage.out coverage.html

docker-build: ## Build Docker image
	docker build -t $(IMAGE_NAME) -f $(DOCKERFILE) $(DOCKER_CONTEXT)

docker-run: ## Run Docker image locally
	docker run --rm -p 8080:8080 $(IMAGE_NAME)

compose-up: ## Start services via Docker Compose
	docker-compose -f $(COMPOSE_FILE) up -d --build

compose-down: ## Stop services and remove containers/volumes
	docker-compose -f $(COMPOSE_FILE) down -v

compose-logs: ## Tail Docker Compose logs
	docker-compose -f $(COMPOSE_FILE) logs -f

help: ## Show this help
	@echo "Available targets:" \
	&& awk 'BEGIN {FS = ":.*## "}; /^[a-zA-Z0-9][a-zA-Z0-9_-]*:.*## / {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST) | sort

# --- Protobuf / gRPC ---
PROTO_DIR := api/proto
PROTO_OUT := internal/genproto
PROTOC := protoc

proto-tools: ## Install protoc Go plugins (requires Go >=1.20)
	@echo "==> Installing protoc Go plugins"
	GO111MODULE=on go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.9
	GO111MODULE=on go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

proto-gen: ## Generate Go code from .proto files into $(PROTO_OUT)
	@echo "==> Generating protobuf and gRPC code"
	@mkdir -p $(PROTO_OUT)
	@FILES=$$(find $(PROTO_DIR) -type f -name "*.proto"); \
	if [ -n "$$FILES" ]; then \
		PATH="$$PATH:$(shell go env GOPATH)/bin" \
		$(PROTOC) -I $(PROTO_DIR) \
		--go_out=$(PROTO_OUT) --go_opt=paths=source_relative \
		--go-grpc_out=$(PROTO_OUT) --go-grpc_opt=paths=source_relative \
		$$FILES; \
	else \
		echo "No .proto files found under $(PROTO_DIR)"; \
	fi

# --- GraphQL ---
GRAPHQL_DIR := api/graphql
GRAPHQL_OUT := internal/graphql
GQLGEN := gqlgen

graphql-tools: ## Install gqlgen for GraphQL code generation
	@echo "==> Installing gqlgen"
	GO111MODULE=on go install github.com/99designs/gqlgen@latest

graphql-gen: ## Generate Go code from GraphQL schema
	@echo "==> Generating GraphQL code"
	@mkdir -p $(GRAPHQL_OUT)
	@if [ -f "$(GRAPHQL_DIR)/gqlgen.yml" ]; then \
		cd $(GRAPHQL_DIR) && \
		PATH="$$PATH:$(shell go env GOPATH)/bin" \
		$(GQLGEN) generate; \
	else \
		echo "No gqlgen.yml found under $(GRAPHQL_DIR)"; \
	fi

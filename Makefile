PROJECT_DIR := $(CURDIR)
PROJECT_BIN := $(PROJECT_DIR)/bin
PROJECT_DOCS := $(PROJECT_DIR)/docs

BINARY_NAME_GATEWAY := gateway
BINARY_NAME_WORKER := worker
BINARY_NAME_VIDEOASK := videoask

BINARY_PATH_GATEWAY := $(PROJECT_BIN)/$(BINARY_NAME_GATEWAY)
BINARY_PATH_WORKER := $(PROJECT_BIN)/$(BINARY_NAME_WORKER)
BINARY_PATH_VIDEOASK := $(PROJECT_BIN)/$(BINARY_NAME_VIDEOASK)


MOQ := $(PROJECT_BIN)/moq
MOQ_VERSION := v0.3.1

GOLANGCI_LINT := $(PROJECT_BIN)/golangci-lint
GOLANGCI_LINT_VERSION := v2.13.2

GO ?= go
GOBIN := $(shell $(GO) env GOBIN)
ifeq ($(strip $(GOBIN)),)
GOBIN := $(shell $(GO) env GOPATH)/bin
endif

SWAG_BIN := $(GOBIN)/swag

# Хост-платформа (Linux/macOS, amd64/arm64): universal'ные цели
# start/stop/run/build-host собирают и запускают бинарники под
# ОС, на которой стоит make, без жёсткого darwin/linux.
GOOS_HOST := $(shell $(GO) env GOOS)
GOARCH_HOST := $(shell $(GO) env GOARCH)
BIN_SUFFIX := -kilg-$(GOOS_HOST)-$(GOARCH_HOST)
BIN_PATH_GATEWAY_HOST := $(PROJECT_BIN)/$(BINARY_NAME_GATEWAY)$(BIN_SUFFIX)
BIN_PATH_WORKER_HOST := $(PROJECT_BIN)/$(BINARY_NAME_WORKER)$(BIN_SUFFIX)
BIN_PATH_VIDEOASK_HOST := $(PROJECT_BIN)/$(BINARY_NAME_VIDEOASK)$(BIN_SUFFIX)

VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo "1.0.0")
BUILD_TIME := $(shell date -u '+%Y-%m-%d_%H:%M:%S')
GIT_COMMIT := $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")

ENV_FILE ?= .env

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-15s\033[0m %s\n", $$1, $$2}'

.PHONY: .install-deps 
.install-deps: ## Install dependencies
	@echo "Installing dependencies..."
	go mod download
	go mod tidy

.install-swag:
	@echo "Installing swag to $(SWAG_BIN)"
	@mkdir -p "$(GOBIN)"
	$(GO) install github.com/swaggo/swag/cmd/swag@latest

.PHONY: .install-moq
.install-moq:  ## Install moq
	@echo "Installing moq..."
	@mkdir -p $(PROJECT_BIN)
	@test -x $(MOQ) || \
		GOBIN=$(PROJECT_BIN) go install github.com/matryer/moq@$(MOQ_VERSION)

.PHONY: .install-linter
.install-linter: ## Install linter
	@echo "Installing golangci-lint $(GOLANGCI_LINT_VERSION)..."
	@mkdir -p $(PROJECT_BIN)
	@test -x $(GOLANGCI_LINT) || \
		curl -sSfL https://golangci-lint.run/install.sh | \
		sh -s -- -b $(PROJECT_BIN) $(GOLANGCI_LINT_VERSION)

.PHONY: lint
lint: .install-linter
	GOFLAGS=-buildvcs=false $(GOLANGCI_LINT) run ./... --config=./.golangci.yml

.PHONY: lint-fast
lint-fast: .install-linter
	GOFLAGS=-buildvcs=false $(GOLANGCI_LINT) run ./... --fast --config=./.golangci.yml

.PHONY: install
install: .install-deps .install-swag .install-moq .install-linter ## Install deps (swag,moq,linter)

.PHONY: fmt
fmt: ## Format code fmt
	@echo "Formatting code..."
	go fmt ./...

.PHONY: vet
vet: ## Check code vet
	@echo "Formatting code..."
	go vet ./...

.PHONY: test-frontend
test-frontend: ## Run admin UI frontend tests (vitest, AUD-37)
	cd frontend && pnpm run test

.PHONY: frontend
frontend: ## Build admin UI frontend (frontend/ -> internal/ui/static)
	@command -v node >/dev/null 2>&1 || { \
		echo "ERROR: node not found in PATH. Install Node.js 20+ (brew install node)."; \
		echo "NOTE: the prebuilt SPA is already committed in internal/ui/static/ —"; \
		echo "      'make frontend' is only required after changing frontend/src."; \
		exit 1; \
	}; \
	if command -v pnpm >/dev/null 2>&1; then \
		cd frontend && \
		pnpm install --no-frozen-lockfile \
			--config.confirmModulesPurge=false && \
		{ [ -t 0 ] && pnpm approve-builds || true; } && \
		pnpm run build; \
	elif command -v npx >/dev/null 2>&1; then \
		echo "pnpm not found — falling back to npx tsc (no global install needed)."; \
		cd frontend && npx --yes -p typescript@5.9.3 tsc -p tsconfig.json && node copy-assets.mjs; \
	else \
		echo "ERROR: neither pnpm nor npx found in PATH. Install Node.js 20+."; \
		echo "NOTE: the prebuilt SPA is already committed in internal/ui/static/ —"; \
		echo "      'make frontend' is only required after changing frontend/src."; \
		exit 1; \
	fi

docs: .install-swag ## Generating Swagger documentation
	@echo "Using Swagger binary: $(SWAG_BIN)"
	@test -x "$(SWAG_BIN)" || { \
		echo "Error: swag was not found at $(SWAG_BIN)"; \
		exit 1; \
	}
	@echo "Generating Swagger documentation..."
	@mkdir -p "$(PROJECT_DOCS)"
	@# --dir перечисляет пакеты с аннотациями (устраняет warning
	@# swag «no Go files in ./» и попадает в /metrics-аннотацию);
	@# при добавлении новых аннотированных пакетов — дополнить.
	"$(SWAG_BIN)" init -g main.go -o "$(PROJECT_DOCS)" --parseInternal --parseDepth 3 --dir cmd/gateway,internal/api,internal/protocol,internal/router,internal/providers

# Serve Swagger UI locally (Опционально не тестировалось)
.PHONY: swagger
swagger: docs
	@echo "Serving Swagger UI on http://localhost:8081/swagger/"
	@docker run --rm -p 8081:8080 -e SWAGGER_JSON=/docs/swagger.json -v $(PWD)/docs:/docs swaggerapi/swagger-ui

#ТЕСТЫ коротко
.PHONY: test
test:   ## Run fast tests
	go test -timeout 30s ./...

#ТЕСТЫ полностью
.PHONY: test-race
test-race: ## Run race tests
	@echo "Running tests..."
	go test -v -race -covermode=atomic -coverpkg=./... -coverprofile=coverage.out ./...
	@echo "Coverage report: coverage.out"

.PHONY: test-watch
test-watch: ## Run tests in watch mode (requires watcher)
	@go test -v ./... -watch

.PHONY: test-cover
test-cover: test ## Run tests with coverage report
	go tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report: coverage.html"
	
.PHONY: test-bench
test-bench: ## Run benchmarks
	go test -bench=. -benchmem ./...

.PHONY: test-unit
test-unit: ## Running the Unit Tests
	@go test -v --cover ./...

# Сборка для Linux (amd64) – go build -o bin/gateway ./cmd/gateway  и  go build -o bin/worker ./cmd/worker
.PHONY: build
build:  ## Builds for Linux (amd64) file name bin/gateway and bin/worker
	@mkdir -p $(PROJECT_BIN)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
		go build \
		-buildvcs=false \
		-o $(BINARY_PATH_GATEWAY) \
		./cmd/gateway \
                && \
                go build \
                -buildvcs=false \
                -o $(BINARY_PATH_WORKER) \
		./cmd/worker \
		&& \
		go build \
		-buildvcs=false \
		-o $(BINARY_PATH_VIDEOASK) \
		./cmd/videoask

# Сборка под хост-платформу (Linux или macOS, amd64/arm64)
.PHONY: build-host
build-host: ## Builds for the host OS/arch (bin/*-kilg-<os>-<arch>)
	@mkdir -p $(PROJECT_BIN)
	CGO_ENABLED=0 \
		go build \
		-buildvcs=false \
		-o $(BIN_PATH_GATEWAY_HOST) \
		./cmd/gateway \
		&& \
		go build \
		-buildvcs=false \
		-o $(BIN_PATH_WORKER_HOST) \
		./cmd/worker \
		&& \
		go build \
		-buildvcs=false \
		-o $(BIN_PATH_VIDEOASK_HOST) \
		./cmd/videoask

# Сборка для Linux (amd64)
.PHONY: build-linux
build-linux: ## Builds for Linux (amd64) file name bin/gateway-kilg-linux-amd64 and bin/worker-kilg-linux-amd64
	@mkdir -p $(PROJECT_BIN)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
		go build \
		-buildvcs=false \
		-o $(PROJECT_BIN)/$(BINARY_NAME_GATEWAY)-kilg-linux-amd64 \
		./cmd/gateway \
		&& \
		go build \
		-buildvcs=false \
		-o $(PROJECT_BIN)/$(BINARY_NAME_WORKER)-kilg-linux-amd64 \
		./cmd/worker \
		&& \
                go build \
                -buildvcs=false \
                -o $(PROJECT_BIN)/$(BINARY_NAME_VIDEOASK)-kilg-linux-amd64 \
                ./cmd/videoask

# Сборка для MAC (amd64)
.PHONY: build-mac
build-mac: ## Builds for Mac (amd64) file name bin/gateway-kilg-darwin-amd64 and bin/worker-kilg-darwin-amd64
	@mkdir -p $(PROJECT_BIN)
	CGO_ENABLED=0 GOOS=darwin GOARCH=amd64 \
		go build \
		-buildvcs=false \
		-o $(PROJECT_BIN)/$(BINARY_NAME_GATEWAY)-kilg-darwin-amd64 \
		./cmd/gateway \
                && \
	        go build \
		-buildvcs=false \
		-o $(PROJECT_BIN)/$(BINARY_NAME_WORKER)-kilg-darwin-amd64 \
		./cmd/worker \
		&& \
		go build \
		-buildvcs=false \
		-o $(PROJECT_BIN)/$(BINARY_NAME_VIDEOASK)-kilg-darwin-amd64 \
		./cmd/videoask

.PHONY: build-ci
build-ci: ## Builds for CI Linux (amd64) file name bin/gateway and bin/worker 
	@mkdir -p $(PROJECT_BIN)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
		go build \
		-buildvcs=false \
		-ldflags "-s -w -X main.commit=$(CI_COMMIT_SHORT_SHA) -X main.buildDate=$(shell date -u +%Y-%m-%dT%H:%M:%SZ)" \
		-o $(BINARY_PATH_GATEWAY) \
		./cmd/gateway \
                && \
                go build \
                -buildvcs=false \
                -ldflags "-s -w -X main.commit=$(CI_COMMIT_SHORT_SHA) -X main.buildDate=$(shell date -u +%Y-%m-%dT%H:%M:%SZ)" \
                -o $(BINARY_PATH_WORKER) \
                ./cmd/worker \
		&& \
		go build \
		-buildvcs=false \
		-ldflags "-s -w -X main.commit=$(CI_COMMIT_SHORT_SHA) -X main.buildDate=$(shell date -u +%Y-%m-%dT%H:%M:%SZ)" \
		-o $(BINARY_PATH_VIDEOASK) \
		./cmd/videoask

.PHONY: run
run: build-host
	@mkdir -p /tmp/llmtest

	@KAFKA_BROKERS=kafka.llm.net:9092 \
	KAFKA_ADDRESS_REWRITE=kafka.llm.net:9093=kafka.llm.net:9092 \
	KAFKA_CONSUMER_START=earliest \
	HTTP_ADDR=:18080 \
	LOG_LEVEL=info \
	OPENAI_BASE_URL=http://REDACTED:19090/v1 \
	OPENAI_MODEL=mock-model \
	nohup $(BIN_PATH_GATEWAY_HOST) \
		> /tmp/llmtest/gateway.log 2>&1 &

	@KAFKA_BROKERS=kafka.llm.net:9092 \
	KAFKA_ADDRESS_REWRITE=kafka.llm.net:9093=kafka.llm.net:9092 \
	KAFKA_CONSUMER_START=earliest \
	WORKER_HTTP_ADDR=:18081 \
	LOG_LEVEL=debug \
	nohup $(BIN_PATH_WORKER_HOST) \
		> /tmp/llmtest/worker.log 2>&1 &

	@echo "LLM gateway and worker started - See /tmp/llmtest/gateway.log and /tmp/llmtest/worker.log"

.PHONY: start
start: build-host ## Start LLM gateway and worker process (rebuild, restart, health-check)
	@mkdir -p /tmp/llmtest
	@# Остановить прежние процессы (в т.ч. запущенные из других
	@# clone'ов репозитория): иначе новый gateway не сможет
	@# забиндиться и запросы продолжит обслуживать устаревший
	@# бинарник (инцидент 2026-12-20: "stream": false игнорировался).
	@pgrep -f '[/](gateway|worker)-kilg-[a-z0-9-]+$$' | xargs -r kill 2>/dev/null || true
	@for i in $$(seq 1 20); do \
		pgrep -f '[/](gateway|worker)-kilg-[a-z0-9-]+$$' >/dev/null 2>&1 || break; \
		sleep 0.5; \
	done
	@test -f "$(ENV_FILE)" || { echo "Missing $(ENV_FILE)"; exit 1; }
	@# Окружение берётся только из $(ENV_FILE): source в той же
	@# оболочке, где запускается бинарник.
	@set -a; . "$(ENV_FILE)"; set +a; \
		nohup $(BIN_PATH_GATEWAY_HOST) \
			> /tmp/llmtest/gateway.log 2>&1 &
	@set -a; . "$(ENV_FILE)"; set +a; \
		nohup $(BIN_PATH_WORKER_HOST) \
			> /tmp/llmtest/worker.log 2>&1 &
	@# Health-check: адрес портов — из того же $(ENV_FILE).
	@set -a; . "$(ENV_FILE)"; set +a; \
		gw_port="$${HTTP_ADDR:-:18080}"; gw_port="$${gw_port#:}"; \
		wk_port="$${WORKER_HTTP_ADDR:-:18081}"; wk_port="$${wk_port#:}"; \
		for i in $$(seq 1 30); do \
			curl -sf "http://127.0.0.1:$${gw_port}/ready" >/dev/null 2>&1 && break; \
			sleep 1; \
		done; \
		if ! curl -sf "http://127.0.0.1:$${gw_port}/ready" >/dev/null 2>&1; then \
			echo "ERROR: gateway not ready on :$${gw_port}; last gateway.log lines:"; \
			tail -5 /tmp/llmtest/gateway.log; exit 1; \
		fi; \
		echo "LOG: gateway ready on :$${gw_port}"; \
		for i in $$(seq 1 30); do \
			curl -sf "http://127.0.0.1:$${wk_port}/health" >/dev/null 2>&1 && break; \
			sleep 1; \
		done; \
		if ! curl -sf "http://127.0.0.1:$${wk_port}/health" >/dev/null 2>&1; then \
			echo "ERROR: worker not ready on :$${wk_port}; last worker.log lines:"; \
			tail -5 /tmp/llmtest/worker.log; exit 1; \
		fi; \
		echo "LOG: worker ready on :$${wk_port}"
	@echo "LOG: LLM gateway and worker started - See /tmp/llmtest/gateway.log and /tmp/llmtest/worker.log"

.PHONY: stop
stop:   ## Stop LLM gateway and worker process
	@pgrep -f '[/](gateway|worker)-kilg-[a-z0-9-]+$$' | xargs -r kill 2>/dev/null || true
	@echo "LOG: LLM gateway and worker stopped"
	
.PHONY: kill
kill:   ## Kill LLM gateway and worker process
	@pkill -f 'bin/worker$$' 2>/dev/null || true
	@pkill -f 'bin/gateway$$' 2>/dev/null || true
	@echo "LLM gateway and worker stopped"

.PHONY: clean
clean:
	rm -rf $(BINARY_PATH_GATEWAY) $(BINARY_PATH_WORKER)
	rm -f $(BIN_PATH_GATEWAY_HOST) $(BIN_PATH_WORKER_HOST)
	rm -f $(BIN_PATH_VIDEOASK_HOST)
	rm -f coverage.out coverage.html
	# docs/swagger.* и docs/docs.go трекаются: не удалять в clean.


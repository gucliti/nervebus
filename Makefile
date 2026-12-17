.PHONY: help build build-go build-web test test-race test-web vet staticcheck check run-nats run-bridge run-bridge-auth run-sim run-web clean clean-data

NATS_ADDR   ?= 127.0.0.1:4222
NATS_URL    ?= nats://$(NATS_ADDR)
NATS_BIN    ?= $(shell [ -x ./bin/nats-server ] && echo ./bin/nats-server || echo nats-server)
BRIDGE_ADDR ?= 127.0.0.1:8081
AUTH_FILE   ?= ./auth.example.json
SIM_INTERVAL ?= 4s
GO_LDFLAGS  := -s -w

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: build-go build-web ## Build static Go binaries and web frontend

build-go: ## Cross-compile static bin/bus-bridge, bin/sim, and bin/bus-runner (CGO_ENABLED=0)
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="$(GO_LDFLAGS)" -o bin/bus-bridge ./cmd/bridge
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="$(GO_LDFLAGS)" -o bin/sim ./cmd/sim
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="$(GO_LDFLAGS)" -o bin/bus-runner ./cmd/runner

build-web: ## Typecheck and build web/ frontend
	cd web && npm run build

test: ## Run all Go unit and integration tests
	go test -count=1 ./...

test-race: ## Run all Go tests with the race detector enabled
	go test -race -count=1 ./...

test-web: ## Run web/ TypeScript unit tests (Vitest)
	cd web && npm test

vet: ## Run go vet across all Go packages
	go vet ./...

staticcheck: ## Run staticcheck across all Go packages (if installed)
	@if command -v staticcheck >/dev/null 2>&1; then \
		staticcheck ./...; \
	else \
		echo "staticcheck not found on PATH; install with: go install honnef.co/go/tools/cmd/staticcheck@latest"; \
		exit 1; \
	fi

check: vet staticcheck test-race test-web ## Run Go vet, staticcheck, race tests, and frontend Vitest tests

run-nats: ## Start local NATS JetStream server (loopback, ./jetstream store)
	$(NATS_BIN) -a 127.0.0.1 -p 4222 -js -sd ./jetstream

run-bridge: build-go ## Start bus-bridge in local --no-auth mode
	./bin/bus-bridge -addr $(BRIDGE_ADDR) -nats $(NATS_URL)

run-bridge-auth: build-go ## Start bus-bridge with team token auth ($(AUTH_FILE))
	./bin/bus-bridge -addr $(BRIDGE_ADDR) -nats $(NATS_URL) -auth-file $(AUTH_FILE)

run-sim: build-go ## Run multi-team agent simulator
	./bin/sim -nats $(NATS_URL) -interval $(SIM_INTERVAL)

run-web: ## Start Vite dev server for the Visual Board
	cd web && npm run dev

clean: ## Remove built binaries and web/dist (keeps bin/nats-server and ./jetstream)
	rm -f bin/bus-bridge bin/sim bin/bus-runner
	rm -rf web/dist

clean-data: ## Delete local JetStream ./jetstream state directory
	rm -rf ./jetstream

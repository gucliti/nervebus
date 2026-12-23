.PHONY: help build build-go build-web dist test test-race test-web test-pi test-dsh vet staticcheck check gate dev dev-web run-nats run-bridge run-bridge-auth run-sim run-web demo-pingpong clean clean-data

NATS_ADDR   ?= 127.0.0.1:4222
NATS_URL    ?= nats://$(NATS_ADDR)
NATS_BIN    ?= $(shell [ -x ./bin/nats-server ] && echo ./bin/nats-server || echo nats-server)
BRIDGE_ADDR ?= 127.0.0.1:8081
MSGBUS_URL  ?= http://$(BRIDGE_ADDR)
AUTH_FILE   ?= ./auth.example.json
SIM_INTERVAL ?= 4s
BASE_VERSION := $(shell tr -d '[:space:]' < VERSION 2>/dev/null || echo 0.1.0)
EXACT_TAG    := $(shell git describe --tags --exact-match 2>/dev/null || true)
GIT_SHA      := $(shell git rev-parse --short HEAD 2>/dev/null || echo dev)
VERSION      ?= $(if $(EXACT_TAG),$(EXACT_TAG),v$(BASE_VERSION)-dev+$(GIT_SHA))
GO_LDFLAGS   := -s -w -X main.version=$(VERSION)

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: build-go build-web ## Build static Go binaries and web frontend

build-go: ## Cross-compile static bin/bus-bridge, bin/sim, and bin/nervebus (CGO_ENABLED=0)
	CGO_ENABLED=0 GOOS=$${TARGETOS:-linux} GOARCH=$${TARGETARCH:-amd64} go build -trimpath -ldflags="$(GO_LDFLAGS)" -o bin/bus-bridge ./cmd/bridge
	CGO_ENABLED=0 GOOS=$${TARGETOS:-linux} GOARCH=$${TARGETARCH:-amd64} go build -trimpath -ldflags="$(GO_LDFLAGS)" -o bin/sim ./cmd/sim
	CGO_ENABLED=0 GOOS=$${TARGETOS:-linux} GOARCH=$${TARGETARCH:-amd64} go build -trimpath -ldflags="$(GO_LDFLAGS)" -o bin/nervebus ./cmd/nervebus

build-web: ## Typecheck and build web/ frontend
	cd web && npm run build

dist: build-web ## Build standalone CLI + Hub release tarball under dist/
	VERSION="$(VERSION)" TARGETOS="$${TARGETOS:-linux}" TARGETARCH="$${TARGETARCH:-amd64}" ./scripts/dist.sh

test: ## Run all Go unit and integration tests
	go test -count=1 ./...

test-race: ## Run all Go tests with the race detector enabled
	go test -race -count=1 ./...

test-web: ## Run web/ TypeScript unit tests (Vitest)
	cd web && npm test

test-pi: ## Run Pi extension regression tests (skips if Pi is not installed)
	timeout 60 node integrations/pi/nervebus.test.mjs

test-dsh: ## Run DeepSeek Harness plugin regression tests
	timeout 60 node integrations/dsh/nervebus.test.mjs

vet: ## Run go vet across all Go packages
	go vet ./...

staticcheck: ## Run staticcheck across all Go packages (if installed)
	@if command -v staticcheck >/dev/null 2>&1; then \
		staticcheck ./...; \
	else \
		echo "staticcheck not found on PATH; install with: go install honnef.co/go/tools/cmd/staticcheck@latest"; \
		exit 1; \
	fi

check: vet staticcheck test-race test-web test-pi test-dsh ## Run Go vet, staticcheck, race tests, Vitest, and Pi/DSH integration tests

gate: check ## Full shift-left quality gate (check + ripwire lint, quality-delta & doc-drift)
	@if command -v ripwire >/dev/null 2>&1; then \
		set -eu; \
		EXCL="--exclude=web/node_modules --exclude=web/dist --exclude=dist --exclude=.adr"; \
		echo "==> ripwire --lint"; \
		LINT_OUT=$$(ripwire . --lint --legend=compact $$EXCL); \
		echo "$$LINT_OUT" | grep -oE 'findings="[0-9]+"'; \
		echo "$$LINT_OUT" | grep -q 'findings="0"'; \
		echo "==> ripwire --quality-delta"; \
		QD_OUT=$$(ripwire . --quality-delta --legend=compact $$EXCL); \
		echo "$$QD_OUT" | grep -oE 'gating="[0-9]+"' | head -n 1; \
		echo "$$QD_OUT" | grep -q 'gating="0"'; \
		echo "==> ripwire --doc-drift"; \
		DD_OUT=$$(ripwire . --doc-drift --legend=compact $$EXCL); \
		echo "$$DD_OUT" | grep -oE 'docs="[0-9]+" clean="[0-9]+"' | head -n 1; \
		DRIFT_TOP=$$(echo "$$DD_OUT" | grep -oE 'drift="[0-9]+"' | head -n 1); \
		echo "$$DRIFT_TOP"; \
		[ "$$DRIFT_TOP" = 'drift="0"' ]; \
	else \
		echo "ripwire not found on PATH; skipping ripwire checks"; \
	fi

dev: ## Start local NATS JetStream + bus-bridge in one terminal (--no-auth)
	./scripts/dev.sh

dev-web: ## Start local NATS JetStream + bus-bridge + Visual Board in one terminal
	./scripts/dev.sh --web

run-nats: ## Start local NATS JetStream server (loopback, ./jetstream store)
	$(NATS_BIN) -a 127.0.0.1 -p 4222 -js -sd ./jetstream

run-bridge: build-go ## Start bus-bridge in local --no-auth mode
	./bin/bus-bridge -addr $(BRIDGE_ADDR) -nats $(NATS_URL)

run-bridge-auth: build-go ## Start bus-bridge with team token auth ($(AUTH_FILE))
	./bin/bus-bridge -addr $(BRIDGE_ADDR) -nats $(NATS_URL) -auth-file $(AUTH_FILE)

run-sim: build-go ## Run multi-team agent simulator (set SIM_TOKEN or MSGBUS_TOKEN in auth mode)
	MSGBUS_TOKEN="$${SIM_TOKEN:-$$MSGBUS_TOKEN}" ./bin/sim -url $(MSGBUS_URL) -interval $(SIM_INTERVAL)

run-web: ## Start Vite dev server for the Visual Board
	cd web && npm run dev

demo-pingpong: build-go ## Run zero-LLM A->B->A auto-reply + L1 dual-mode wakeup demo
	./scripts/demo-pingpong.sh

clean: ## Remove built binaries, web/dist, and dist/ (keeps bin/nats-server and ./jetstream)
	rm -f bin/bus-bridge bin/sim bin/nervebus bin/bus-runner
	rm -rf web/dist dist

clean-data: ## Delete local JetStream ./jetstream state directory
	rm -rf ./jetstream

.PHONY: help build build-go build-web dist test test-race test-web test-pi test-dsh vet staticcheck lint-go lint-sh check gate audit smoke-board hygiene dev dev-web run-nats run-bridge run-bridge-auth run-sim run-web demo-pingpong clean clean-data

NATS_ADDR   ?= 127.0.0.1:4222
NATS_URL    ?= nats://$(NATS_ADDR)
NATS_BIN    ?= $(shell [ -x ./bin/nats-server ] && echo ./bin/nats-server || echo nats-server)
BRIDGE_ADDR ?= 127.0.0.1:8081
MSGBUS_URL  ?= http://$(BRIDGE_ADDR)
AUTH_FILE   ?= ./auth.example.json
HUB_LEDGER  ?= ./jetstream/hub-ledger.log
SIM_INTERVAL ?= 4s
BASE_VERSION := $(shell tr -d '[:space:]' < VERSION 2>/dev/null || echo 0.2.0)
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

check: vet staticcheck ## Run Go vet, staticcheck, then race tests, Vitest, Pi/DSH tests, golangci-lint and shellcheck in parallel
	@set -u; \
	LOGDIR=$$(mktemp -d); pids=""; done=0; \
	tree() { command -v pgrep >/dev/null 2>&1 || return 0; for c in $$(pgrep -P "$$1" 2>/dev/null); do tree "$$c"; echo "$$c"; done; }; \
	reap() { all=""; for p in $$pids; do all="$$all $$(tree "$$p") $$p"; done; \
		kill -TERM $$all 2>/dev/null; sleep 0.5; kill -KILL $$all 2>/dev/null; true; }; \
	trap '[ "$$done" = 1 ] || reap; rm -rf "$$LOGDIR"' EXIT; \
	trap 'exit 130' INT; trap 'exit 143' TERM; \
	for t in test-race test-web test-pi test-dsh lint-go lint-sh; do \
		( $(MAKE) --no-print-directory $$t > "$$LOGDIR/$$t.log" 2>&1; echo $$? > "$$LOGDIR/$$t.rc" ) & \
		pids="$$pids $$!"; \
	done; \
	wait; done=1; \
	rc=0; \
	for t in test-race test-web test-pi test-dsh lint-go lint-sh; do \
		echo "==> $$t (exit $$(cat "$$LOGDIR/$$t.rc"))"; cat "$$LOGDIR/$$t.log"; \
		[ "$$(cat "$$LOGDIR/$$t.rc")" = 0 ] || rc=1; \
	done; \
	exit $$rc

gate: check ## Full shift-left quality gate (check + ripwire lint, quality-delta & doc-drift)
	@echo "==> ripwire quality acks (.ripwire_quality_acks, local and untracked)"; \
	if [ -f .ripwire_quality_acks ] && grep -qE '^ack ' .ripwire_quality_acks; then \
		echo "acks: $$(grep -cE '^ack ' .ripwire_quality_acks)"; \
		grep -E '^ack ' .ripwire_quality_acks | awk '{ p=""; r=""; for (i=5; i<=NF; i++) if ($$i ~ /^p=/) { p=substr($$i,3); for (j=i+1; j<=NF; j++) r=r " " $$j; break } print "  " $$2 " " p r }' | cut -c1-200; \
	else \
		echo "acks: none"; \
	fi
	@if command -v ripwire >/dev/null 2>&1; then \
		set -eu; \
		EXCL="--exclude=web/node_modules --exclude=web/dist --exclude=dist --exclude=.adr"; \
		echo "==> ripwire --lint"; \
		LINT_OUT=$$(ripwire . --lint --legend=compact $$EXCL); \
		echo "$$LINT_OUT" | grep -oE 'findings="[0-9]+"'; \
		echo "$$LINT_OUT" | grep -q 'findings="0"'; \
		echo "==> ripwire --quality-delta"; \
		QD_OUT=$$(ripwire . --quality-delta --legend=compact $$EXCL || true); \
		GATING=$$(echo "$$QD_OUT" | grep -oE 'gating="[0-9]+"' | head -n 1); \
		echo "$$GATING"; \
		[ "$$GATING" = 'gating="0"' ] || { echo "$$QD_OUT" | grep -oE '<r [^>]*gating="1"[^>]*>'; exit 1; }; \
		echo "==> ripwire --doc-drift"; \
		DD_OUT=$$(ripwire . --doc-drift --legend=compact $$EXCL); \
		echo "$$DD_OUT" | grep -oE 'docs="[0-9]+" clean="[0-9]+"' | head -n 1; \
		DRIFT_TOP=$$(echo "$$DD_OUT" | grep -oE 'drift="[0-9]+"' | head -n 1); \
		echo "$$DRIFT_TOP"; \
		[ "$$DRIFT_TOP" = 'drift="0"' ]; \
	else \
		echo "ripwire not found on PATH; skipping ripwire checks"; \
	fi

audit: ## Optional deep audit (not in gate): vet, staticcheck and any installed golangci-lint, govulncheck, shellcheck, deadcode, gitleaks
	@set -u; rc=0; ran=""; skipped=""; \
	run() { name=$$1; shift; bin=$$(command -v "$$name" 2>/dev/null) || { skipped="$$skipped $$name"; return 0; }; \
		echo "==> $$name"; \
		if [ "$$name" != go ] && ! ./scripts/tool-fresh.sh "$$bin"; then rc=1; return 0; fi; \
		"$$@" || { echo "audit: $$name failed"; rc=1; }; ran="$$ran $$name"; }; \
	run go go vet ./...; \
	run staticcheck staticcheck ./...; \
	run golangci-lint golangci-lint run ./...; \
	run govulncheck govulncheck ./...; \
	run shellcheck shellcheck scripts/*.sh; \
	run deadcode deadcode -test ./...; \
	run gitleaks gitleaks git --no-banner --redact .; \
	echo "audit: ran:$${ran:- none}; not installed:$${skipped:- none}"; \
	exit $$rc

smoke-board: ## Optional local browser smoke of the built Board in blood-browser (not in gate; needs make build and blood-browser on PATH, in ~/.local/bin or via BLOOD_BROWSER)
	@./scripts/smoke-board.sh

lint-go: ## Run golangci-lint with .golangci.yml (skipped when not installed; fails when built with an older Go than go.mod)
	@if command -v golangci-lint >/dev/null 2>&1; then \
		./scripts/tool-fresh.sh "$$(command -v golangci-lint)" || { echo "lint-go: rebuild golangci-lint"; exit 1; }; \
		golangci-lint run ./...; \
	else \
		echo "golangci-lint not found on PATH; install with: go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest"; \
	fi

lint-sh: ## Run shellcheck on scripts/*.sh (skipped when not installed)
	@if command -v shellcheck >/dev/null 2>&1; then \
		shellcheck scripts/*.sh; \
	else \
		echo "shellcheck not found on PATH"; \
	fi

hygiene: ## Scan HEAD filenames + pending added lines for secret shapes, internal doc names/IDs and unintended new .md (opt-in; not in gate)
	@set -eu; \
	REPO="$${HYGIENE_REPO:-.}"; \
	echo "==> hygiene: filenames"; \
	PENDING_NEW=$$(git -C "$$REPO" diff --name-only --diff-filter=A HEAD; git -C "$$REPO" ls-files --others --exclude-standard); \
	HEAD_NEW=$$(git -C "$$REPO" diff-tree --root --no-commit-id --name-only --diff-filter=A -r HEAD); \
	BAD_MD=$$(printf '%s\n' "$$PENDING_NEW" "$$HEAD_NEW" | grep -E '[.]md$$' | grep -vE '(^|/)README[.]md$$|^docs/PROTOCOL[.]md$$' || true); \
	if [ -n "$$BAD_MD" ]; then echo "hygiene: unintended new markdown: $$BAD_MD"; exit 1; fi; \
	CHANGED=$$(git -C "$$REPO" diff --name-only HEAD; git -C "$$REPO" diff-tree --root --no-commit-id --name-only -r HEAD; printf '%s\n' "$$PENDING_NEW"); \
	BAD_NAME=$$(printf '%s\n' "$$CHANGED" | grep -E 'TECH[_]DEBT|CHANGE[L]OG|REVIEW-[0-9]{4}|PLAN[_]ONBOARDING|[.]adr/|[.]env$$|auth[.]json$$|[.](pem|key)$$' || true); \
	if [ -n "$$BAD_NAME" ]; then echo "hygiene: internal doc or secret-shaped filename: $$BAD_NAME"; exit 1; fi; \
	echo "==> hygiene: added lines"; \
	HITS=$$( { git -C "$$REPO" diff --no-color --unified=0 HEAD | awk '/^diff --git /{h=0; next} /^@@/{h=1; next} h && /^\+/{print substr($$0,2)}'; \
	  (cd "$$REPO" && git ls-files -z --others --exclude-standard | xargs -0 -r sed 's/^/+/'); } | \
	  grep -nE 'TECH[_]DEBT|CHANGE[L]OG|REVIEW-[0-9]{4}|PLAN[_]ONBOARDING|[.]adr/|ADR-[0-9]{4}|(^|[^[:alnum:]_])B[1-6]([^[:alnum:]_]|$$)|Lead[e]rs|BEGIN[[:space:]]+(RSA|EC|OPENSSH|DSA)[[:space:]]+PRIVATE|nats://[[:alnum:]_]+:[^@[:space:]]+@|Bearer[[:space:]]+[A-Za-z0-9._-]{20,}|(passw(or)?d|secr[e]t|api[_-]key|access[_-]token)[[:space:]]*[:=][[:space:]]*[^[:space:],;]{8,}' || true); \
	if [ -n "$$HITS" ]; then echo "hygiene: leaked secrets / internal references in added lines:"; echo "$$HITS"; exit 1; fi; \
	echo "hygiene: clean"

dev: ## Start local NATS JetStream + bus-bridge in one terminal (token auth, auth.example.json)
	./scripts/dev.sh

dev-web: ## Start local NATS JetStream + bus-bridge + Visual Board in one terminal
	./scripts/dev.sh --web

run-nats: ## Start local NATS JetStream server (loopback, ./jetstream store)
	$(NATS_BIN) -a 127.0.0.1 -p 4222 -js -sd ./jetstream

run-bridge: build-go ## Start bus-bridge in --no-auth mode (non-production, Board/producer only; hub clients refused)
	./bin/bus-bridge -addr $(BRIDGE_ADDR) -nats $(NATS_URL) -hub-ledger $(HUB_LEDGER)

run-bridge-auth: build-go ## Start bus-bridge with team token auth ($(AUTH_FILE))
	./bin/bus-bridge -addr $(BRIDGE_ADDR) -nats $(NATS_URL) -auth-file $(AUTH_FILE) -hub-ledger $(HUB_LEDGER)

run-sim: build-go ## Run multi-team agent simulator (set SIM_TOKEN or MSGBUS_TOKEN in auth mode)
	MSGBUS_TOKEN="$${SIM_TOKEN:-$$MSGBUS_TOKEN}" ./bin/sim -url $(MSGBUS_URL) -interval $(SIM_INTERVAL)

run-web: ## Start Vite dev server for the Visual Board
	cd web && npm run dev

demo-pingpong: build-go ## Run zero-LLM A->B->A auto-reply + L1 direct-reply demo on the hub (token auth)
	./scripts/demo-pingpong.sh

clean: ## Remove built binaries, web/dist, and dist/ (keeps bin/nats-server and ./jetstream)
	rm -f bin/bus-bridge bin/sim bin/nervebus bin/bus-runner
	rm -rf web/dist dist

clean-data: ## Delete local JetStream ./jetstream state directory (also wipes the default hub ledger)
	rm -rf ./jetstream

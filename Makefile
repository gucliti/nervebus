.PHONY: help build build-go build-web dist test test-race test-web test-e2e-bin test-pi test-dsh test-conformance vet staticcheck lint-go lint-sh lint-skill check gate audit smoke-board drill-backup test-observer review-digest hygiene dev dev-web run-nats run-bridge run-bridge-auth run-sim run-web demo-pingpong clean clean-data

NATS_ADDR   ?= 127.0.0.1:4222
NATS_URL    ?= nats://$(NATS_ADDR)
NATS_BIN    ?= $(shell [ -x ./bin/nats-server ] && echo ./bin/nats-server || echo nats-server)
BRIDGE_ADDR ?= 127.0.0.1:8081
MSGBUS_URL  ?= http://$(BRIDGE_ADDR)
AUTH_FILE   ?= ./auth.example.json
HUB_LEDGER  ?= ./jetstream/hub-ledger.log
SIM_INTERVAL ?= 4s
BASE_VERSION := $(shell tr -d '[:space:]' < VERSION 2>/dev/null || echo 0.2.7)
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

test-e2e-bin: ## Run the real-binary E2E smoke (compiled bus-bridge + nervebus + nats-server on ephemeral ports in a temp dir)
	go test -count=1 -v -run TestBinaryE2E ./cmd/nervebus

test-web: ## Run web/ TypeScript unit tests (Vitest)
	cd web && npm test

test-pi: ## Run Pi extension regression tests (skips if Pi is not installed)
	timeout 60 node integrations/pi/nervebus.test.mjs

test-dsh: ## Run DeepSeek Harness plugin regression tests
	timeout 60 node integrations/dsh/nervebus.test.mjs

test-conformance: ## Black-box conformance: PROTOCOL section 10 on a real temp bridge, then the reference shim behind a fault-injecting proxy (needs python3 >= 3.8, go and nats-server)
	@command -v python3 >/dev/null 2>&1 || { echo "test-conformance: python3 (>= 3.8) not found"; exit 1; }
	@python3 -c 'import sys; sys.exit(sys.version_info < (3, 8))' || { echo "test-conformance: python3 >= 3.8 required"; exit 1; }
	@command -v "$(NATS_BIN)" >/dev/null 2>&1 || { echo "test-conformance: nats-server not found ($(NATS_BIN))"; exit 1; }
	@NATS_SERVER_BIN="$(NATS_BIN)" python3 scripts/conformance-test.py

vet: ## Run go vet across all Go packages
	go vet ./...

staticcheck: ## Run staticcheck across all Go packages (if installed)
	@if command -v staticcheck >/dev/null 2>&1; then \
		staticcheck ./...; \
	else \
		echo "staticcheck not found on PATH; install with: go install honnef.co/go/tools/cmd/staticcheck@latest"; \
		exit 1; \
	fi

check: vet staticcheck ## Run Go vet, staticcheck, then race tests, Vitest, Pi/DSH tests, golangci-lint and shellcheck in parallel, then test-conformance serially (SKIP when python3 or nats-server is missing)
	@set -u; \
	LOGDIR=$$(mktemp -d); pids=""; done=0; \
	tree() { command -v pgrep >/dev/null 2>&1 || return 0; for c in $$(pgrep -P "$$1" 2>/dev/null); do tree "$$c"; echo "$$c"; done; }; \
	reap() { all=""; for p in $$pids; do all="$$all $$(tree "$$p") $$p"; done; \
		kill -TERM $$all 2>/dev/null; sleep 0.5; kill -KILL $$all 2>/dev/null; true; }; \
	trap '[ "$$done" = 1 ] || reap; rm -rf "$$LOGDIR"' EXIT; \
	trap 'exit 130' INT; trap 'exit 143' TERM; \
	for t in test-race test-web test-pi test-dsh lint-go lint-sh lint-skill; do \
		( $(MAKE) --no-print-directory $$t > "$$LOGDIR/$$t.log" 2>&1; echo $$? > "$$LOGDIR/$$t.rc" ) & \
		pids="$$pids $$!"; \
	done; \
	wait; done=1; \
	rc=0; \
	for t in test-race test-web test-pi test-dsh lint-go lint-sh lint-skill; do \
		echo "==> $$t (exit $$(cat "$$LOGDIR/$$t.rc"))"; cat "$$LOGDIR/$$t.log"; \
		[ "$$(cat "$$LOGDIR/$$t.rc")" = 0 ] || rc=1; \
	done; \
	if command -v python3 >/dev/null 2>&1 && python3 -c 'import sys; sys.exit(sys.version_info < (3, 8))' && command -v "$(NATS_BIN)" >/dev/null 2>&1; then \
		echo "==> test-conformance (serial, after the parallel jobs)"; \
		$(MAKE) --no-print-directory test-conformance || rc=1; \
	else \
		echo "==> test-conformance (SKIP: python3 >= 3.8 or nats-server not found)"; \
	fi; \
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

drill-backup: ## Optional cold backup/restore drill on a throwaway stack (not in gate; needs nats-server and bin/bus-bridge or go)
	@python3 scripts/backup-restore-drill.py

test-observer: ## Optional end-to-end test of examples/observer-tools on a throwaway stack (not in gate; needs nats-server, go or bin binaries)
	@python3 scripts/observer-tools-test.py

review-digest: ## Print the exact-digest block for a review request (HEAD, status, diff and untracked sha256; optional REVIEW_EXCLUDE=<regex> excludes extra local files; it matches the path, without the status prefix)
	@echo "HEAD: $$(git rev-parse HEAD) ($$(git rev-parse --short HEAD))"; \
	echo "STATUS:"; \
	if [ -n "$(REVIEW_EXCLUDE)" ]; then \
		git status -s | while IFS= read -r l; do printf '%s\n' "$${l#???}" | grep -qE '$(REVIEW_EXCLUDE)' || printf '%s\n' "$$l"; done; \
	else \
		git status -s; \
	fi; \
	echo "GIT_DIFF_SHA256: $$(git diff | sha256sum | awk '{print $$1}')"; \
	echo "UNTRACKED_SHA256:"; \
	( if [ -n "$(REVIEW_EXCLUDE)" ]; then \
		git ls-files --others --exclude-standard | grep -vE '$(REVIEW_EXCLUDE)' || true; \
	else \
		git ls-files --others --exclude-standard; \
	fi ) | LC_ALL=C sort | while IFS= read -r f; do \
		[ -n "$$f" ] && echo "$$f $$(sha256sum "$$f" | awk '{print $$1}')"; \
	done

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

lint-skill: ## Lint skills/nervebus (size budget, frontmatter, references links, no orphans)
	@./scripts/lint-skill.sh

hygiene: ## Scan every commit in $(HYGIENE_BASE)..HEAD plus worktree/untracked for secret shapes, internal doc names/IDs and unintended new .md (opt-in; not in gate; base defaults to origin/main, fail-closed)
	@set -eu; \
	REPO="$${HYGIENE_REPO:-.}"; \
	BASE="$${HYGIENE_BASE:-origin/main}"; \
	if ! git -C "$$REPO" rev-parse --verify --quiet "$$BASE^{commit}" >/dev/null; then \
		echo "hygiene: cannot resolve base '$$BASE' (fetch origin or set HYGIENE_BASE=<rev>); refusing to scan less than the full range"; exit 1; \
	fi; \
	echo "==> hygiene: filenames ($$BASE..HEAD, worktree, untracked)"; \
	RANGE_ADDED=$$(git -C "$$REPO" log --format= -m --name-only --diff-filter=A --no-renames "$$BASE..HEAD"); \
	RANGE_ALL=$$(git -C "$$REPO" log --format= -m --name-only --no-renames "$$BASE..HEAD"); \
	PENDING_NEW=$$(git -C "$$REPO" diff --no-renames --name-only --diff-filter=A HEAD; git -C "$$REPO" ls-files --others --exclude-standard); \
	BAD_MD=$$(printf '%s\n' "$$PENDING_NEW" "$$RANGE_ADDED" | grep -E '[.]md$$' | grep -vE '(^|/)README[.]md$$|^docs/PROTOCOL[.]md$$|^skills/nervebus/references/[a-z0-9_-]+[.]md$$' || true); \
	if [ -n "$$BAD_MD" ]; then echo "hygiene: unintended new markdown: $$BAD_MD"; exit 1; fi; \
	CHANGED=$$(git -C "$$REPO" diff --name-only HEAD; printf '%s\n' "$$RANGE_ALL" "$$PENDING_NEW"); \
	BAD_NAME=$$(printf '%s\n' "$$CHANGED" | grep -E 'TECH[_]DEBT|CHANGE[L]OG|REVIEW-[0-9]{4}|PLAN[_]ONBOARDING|[.]adr/|[.]env$$|auth[.]json$$|[.](pem|key)$$' || true); \
	if [ -n "$$BAD_NAME" ]; then echo "hygiene: internal doc or secret-shaped filename: $$BAD_NAME"; exit 1; fi; \
	echo "==> hygiene: added lines (each commit in range, then worktree and untracked)"; \
	HITS=$$( { git -C "$$REPO" log --format='commit %H' --no-color --unified=0 -p -m --no-renames "$$BASE..HEAD" | awk '/^(commit |diff --git )/{h=0; next} /^@@/{h=1; next} h && /^\+/{print substr($$0,2)}'; \
	  git -C "$$REPO" diff --no-color --unified=0 HEAD | awk '/^diff --git /{h=0; next} /^@@/{h=1; next} h && /^\+/{print substr($$0,2)}'; \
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

SHELL := /bin/bash
.DEFAULT_GOAL := help

ROOT := $(CURDIR)
GO ?= go
PNPM ?= pnpm
WEB := web
BIN := bin
COMPOSE := docker compose -f deploy/docker-compose.yml

# The Go binaries do not read .env themselves. Targets that make live calls
# source it when present, the same way a shell would: set -a; . ./.env; set +a.
ENV_FILE := $(ROOT)/.env
LOAD_ENV = set -a; [ -f "$(ENV_FILE)" ] && . "$(ENV_FILE)"; set +a;

.PHONY: help build go-build run test test-race vet proto proto-check proto-golden web-install web-dev web-lint web-format-check web-typecheck web-test web-build dev dev-photon dev-down dev-reset ci test-echo-restart clean eval eval-collect eval-label llm-smoke sources-check demo-check pause resume intake-status replay

help: ## List targets
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-20s %s\n", $$1, $$2}'

build: go-build ## Build bin/dor, bin/probe and bin/replayer

go-build:
	@mkdir -p $(BIN)
	$(GO) build -o $(BIN)/dor ./cmd/dor
	$(GO) build -o $(BIN)/probe ./tools/probe
	$(GO) build -o $(BIN)/replayer ./tools/replayer

# Operator release/rollback hold: docs/operations.md#mandatory-gateway-and-web-worker-release-gate
run: build ## Build and run dor (AGENTS=classify,plot; PAUSED=1 starts with news intake paused; loads .env)
	$(LOAD_ENV) ./$(BIN)/dor run --agents=$(or $(AGENTS),all) $(if $(PAUSED),--intake-paused)

replay: go-build ## Replay the latest recorded day at 10× into the local stack (DAY=, RATE=)
	$(LOAD_ENV) ./$(BIN)/replayer -dir $${DOR_RECORD_DIR:?set DOR_RECORD_DIR} $(if $(DAY),-day $(DAY),) -rate $(or $(RATE),10)

test: ## Go tests
	$(GO) test ./...

test-race: ## Go tests with the race detector
	$(GO) test -race ./...

vet: ## go vet
	$(GO) vet ./...

web-install: ## Install web dependencies from the lockfile
	cd $(WEB) && $(PNPM) install --frozen-lockfile

proto: ## Regenerate Go and TypeScript protobuf code
	@test -x $(WEB)/node_modules/.bin/buf || (cd $(WEB) && $(PNPM) install --frozen-lockfile)
	@test -x $(WEB)/node_modules/.bin/protoc-gen-es || (cd $(WEB) && $(PNPM) install --frozen-lockfile)
	PATH="$(ROOT)/$(WEB)/node_modules/.bin:$$PATH" $(WEB)/node_modules/.bin/buf generate
	@echo "proto: generated internal/pb/dorv1 and web/src/gen"

proto-check: ## Fail if regenerating protobuf changes the checked-in output
	./tools/proto-check.sh

proto-golden: ## Rewrite proto/testdata golden binaries (explicit update only)
	$(GO) test ./internal/pb/dorv1 -run TestWriteGolden -update

web-dev: ## Run the Vite dev server
	cd $(WEB) && $(PNPM) dev

web-lint: ## ESLint
	cd $(WEB) && $(PNPM) lint

web-format-check: ## Prettier check
	cd $(WEB) && $(PNPM) format:check

web-typecheck: ## tsc --noEmit
	cd $(WEB) && $(PNPM) typecheck

web-test: ## Vitest
	cd $(WEB) && $(PNPM) test

# Building does not authorize publishing; see docs/operations.md#mandatory-gateway-and-web-worker-release-gate
web-build: ## Production web build
	cd $(WEB) && $(PNPM) build

dev: ## Start the default compose services (Postgres + TEI) and wait
	$(COMPOSE) up -d --wait
	$(COMPOSE) ps

dev-photon: ## Start Photon too (profile: photon)
	$(COMPOSE) --profile photon up -d --wait
	$(COMPOSE) ps

dev-down: ## Stop compose services, keep volumes
	$(COMPOSE) down

dev-reset: ## Stop compose services and delete volumes
	$(COMPOSE) down -v

ci: web-install proto-check vet test-race go-build web-lint web-format-check web-typecheck web-test web-build ## Everything CI runs
	@echo "ci: all checks passed"

test-echo-restart: ## Kill -9 the echo agent mid-stream and verify no duplicate output
	./scripts/test-echo-restart.sh

eval: ## Run the model eval (mock backends when no API keys are set; loads .env)
	$(LOAD_ENV) $(GO) run ./eval/cmd/eval

eval-collect: ## Rebuild eval/data candidates from public RSS (network; reviewed diff)
	$(GO) run ./eval/cmd/collect

eval-label: ## Label the eval set interactively (SET=articles|pairs LABELER=human:<name>)
	@test -n "$(LABELER)" || (echo "LABELER is required, e.g. make eval-label LABELER=human:your-name" && exit 1)
	$(GO) run ./eval/cmd/label -set $(or $(SET),articles) -labeler "$(LABELER)"

llm-smoke: ## Verify Claude prompt caching; skips without ANTHROPIC_API_KEY
	$(GO) run ./eval/cmd/llm-smoke

sources-check: ## Fetch and verify every source in the seed list (network; JSON on stdout)
	$(GO) run ./tools/feedcheck -sources deploy/sources/sources.yaml

pause: build ## Pause news intake on the running stack: no new articles, no jev calls, globe stays
	./$(BIN)/dor intake pause

resume: build ## Resume news intake on the running stack
	./$(BIN)/dor intake resume

intake-status: build ## Show whether news intake is paused
	./$(BIN)/dor intake status

demo-check: ## Read-only preflight check that the local stack is ready to demo
	$(GO) run ./tools/democheck $(DEMO_CHECK_ARGS)

clean: ## Remove build outputs
	rm -rf $(BIN) $(WEB)/dist

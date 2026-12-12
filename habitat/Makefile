SHELL := /bin/bash
ROOT := $(abspath $(CURDIR))
BIN_DIR := $(ROOT)/bin
UI_DIR := $(ROOT)/ui
DIST_DIR := $(ROOT)/internal/web/dist
BINARY := habitat

.PHONY: dev build build-ui build-backend clean tidy fmt test check demo

dev: $(DIST_DIR) ## Run backend (with auto-reload) and UI dev server via shoreman
	./scripts/shoreman.sh Procfile

$(DIST_DIR): ## Ensure dist dir exists (full build or placeholder)
	@mkdir -p $(DIST_DIR)
	@if [ ! -f $(DIST_DIR)/index.html ]; then \
		echo '<!doctype html><html><body>dev</body></html>' > $(DIST_DIR)/index.html; \
	fi

build: build-ui build-backend ## Build UI assets and Go binary

build-ui: ## Compile the React dashboard bundle (Elanor)
	cd $(UI_DIR) && npm install
	cd $(UI_DIR) && npm run build

build-backend: ## Build the Habitat dashboard server binary
	@mkdir -p $(BIN_DIR)
	cd $(ROOT) && go build -o $(BIN_DIR)/$(BINARY) ./cmd/habitat

fmt: ## Format Go and UI sources
	cd $(ROOT) && gofmt -w $$(find . -name '*.go' -not -path './ui/node_modules/*')
	cd $(UI_DIR) && npx prettier --write src index.html vite.config.ts

demo: ## Generate live Absurd traffic to watch (ABSURD_DATABASE_URL, default postgresql://localhost/absurd)
	cd $(ROOT) && uv run scripts/demo.py $(ARGS)

test: $(DIST_DIR) ## Run Go tests; set HABITAT_TEST_DB_URL to include the Postgres integration tests
	cd $(ROOT) && go test ./...

check: $(DIST_DIR) ## Vet and test the backend, typecheck the UI
	cd $(ROOT) && go vet ./... && go test ./...
	cd $(UI_DIR) && npx tsc --noEmit

tidy: ## Clean go module dependencies
	cd $(ROOT) && go mod tidy

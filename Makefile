# go-quepaxa Makefile
# Testing, linting, benchmarks, and quality checks for the QuePaxa
# consensus protocol library.

# ------------------------------------------------------------------------------
# Configuration
# ------------------------------------------------------------------------------

BUILD_DIR := bin

# ------------------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------------------

# Print a message in bold
define echo
	@echo "\033[1m>> $(1)\033[0m"
endef

# ------------------------------------------------------------------------------
# Default target
# ------------------------------------------------------------------------------

.PHONY: help
help: ## Show this help message
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ------------------------------------------------------------------------------
# Build targets
# ------------------------------------------------------------------------------

.PHONY: build
build: ## Compile the package
	$(call echo,"Building package")
	go build ./...

# ------------------------------------------------------------------------------
# Test targets
# ------------------------------------------------------------------------------

.PHONY: test
test: ## Run all unit tests
	$(call echo,"Running tests")
	go test -v -count=1 ./...

.PHONY: test-short
test-short: ## Run short tests only (skips slow integration profiles)
	$(call echo,"Running short tests")
	go test -short -count=1 ./...

.PHONY: test-race
test-race: ## Run tests with the race detector
	$(call echo,"Running tests with race detector")
	go test -race -count=1 -timeout 300s ./...

.PHONY: test-integration
test-integration: ## Run the N-node cluster integration test with perf report
	$(call echo,"Running cluster integration test")
	go test -v -count=1 -run TestClusterIntegration -timeout 300s ./...

.PHONY: test-consensus
test-consensus: ## Run proposer/recorder consensus tests only
	$(call echo,"Running consensus tests")
	go test -v -count=1 -run 'TestFastPath|TestAgreement|TestLeaderless|TestMinority|TestCatchUp|TestISR|TestRecorder' ./...

.PHONY: test-smr
test-smr: ## Run SMR node-layer tests only
	$(call echo,"Running SMR tests")
	go test -v -count=1 -run 'TestSMR|TestNode|TestBatch' ./...

# ------------------------------------------------------------------------------
# Coverage
# ------------------------------------------------------------------------------

.PHONY: coverage
coverage: ## Generate test coverage report
	$(call echo,"Generating coverage report")
	@mkdir -p $(BUILD_DIR)
	go test -count=1 -coverprofile=$(BUILD_DIR)/coverage.out ./...
	go tool cover -html=$(BUILD_DIR)/coverage.out -o $(BUILD_DIR)/coverage.html
	@echo "  -> $(BUILD_DIR)/coverage.html"

.PHONY: coverage-summary
coverage-summary: ## Print coverage summary
	$(call echo,"Coverage summary")
	@mkdir -p $(BUILD_DIR)
	go test -count=1 -coverprofile=$(BUILD_DIR)/coverage.out ./...
	go tool cover -func=$(BUILD_DIR)/coverage.out | tail -1

# ------------------------------------------------------------------------------
# Linting & formatting
# ------------------------------------------------------------------------------

.PHONY: fmt
fmt: ## Format all Go source files
	$(call echo,"Formatting code")
	@find . -path ./vendor -prune -o -name '*.go' -print0 | xargs -0 gofmt -w -s

.PHONY: fmt-check
fmt-check: ## Check if code is formatted
	$(call echo,"Checking code formatting")
	@UNFMT=$$(find . -path ./vendor -prune -o -name '*.go' -print0 | xargs -0 gofmt -l); \
	if [ -n "$$UNFMT" ]; then \
		echo "The following files need formatting:"; \
		echo "$$UNFMT"; \
		exit 1; \
	fi
	@echo "  All files are formatted."

.PHONY: vet
vet: ## Run go vet
	$(call echo,"Running go vet")
	go vet ./...

.PHONY: lint
lint: fmt-check vet ## Run all available linters (fmt-check + vet + optional tools)
	$(call echo,"Running linters")
	@if command -v golangci-lint >/dev/null 2>&1; then \
		echo "  -> golangci-lint"; \
		golangci-lint run ./...; \
	else \
		echo "  -> golangci-lint not installed (skip: https://golangci-lint.run/usage/install/)"; \
	fi
	@if command -v staticcheck >/dev/null 2>&1; then \
		echo "  -> staticcheck"; \
		staticcheck ./...; \
	else \
		echo "  -> staticcheck not installed (skip: go install honnef.co/go/tools/cmd/staticcheck@latest)"; \
	fi
	@if command -v gosec >/dev/null 2>&1; then \
		echo "  -> gosec"; \
		gosec -quiet ./...; \
	else \
		echo "  -> gosec not installed (skip: go install github.com/securego/gosec/v2/cmd/gosec@latest)"; \
	fi

# ------------------------------------------------------------------------------
# Quality & security checks
# ------------------------------------------------------------------------------

.PHONY: check
check: fmt-check vet test test-race ## Run the full quality check suite
	$(call echo,"Full quality check complete")

.PHONY: check-ci
check-ci: fmt-check vet test ## Run CI-friendly quality checks (no race — slower)
	$(call echo,"CI checks complete")

.PHONY: mod-verify
mod-verify: ## Verify module dependencies
	$(call echo,"Verifying modules")
	go mod verify
	go mod tidy
	@if [ -n "$$(git diff --name-only go.mod go.sum 2>/dev/null)" ]; then \
		echo "go.mod or go.sum changed after tidy — please commit changes"; \
		exit 1; \
	fi

.PHONY: mod-tidy
mod-tidy: ## Tidy module dependencies
	$(call echo,"Tidying modules")
	go mod tidy

# ------------------------------------------------------------------------------
# Benchmarks
# ------------------------------------------------------------------------------

.PHONY: benchmark
benchmark: ## Run all benchmarks (consensus core + SMR throughput)
	$(call echo,"Running benchmarks")
	go test -run '^$$' -bench=. -benchmem -benchtime 2s ./...

.PHONY: benchmark-fastpath
benchmark-fastpath: ## Run leader fast-path benchmarks only
	$(call echo,"Running fast-path benchmarks")
	go test -run '^$$' -bench 'BenchmarkFastPath' -benchmem ./...

.PHONY: benchmark-smr
benchmark-smr: ## Run SMR throughput benchmarks only
	$(call echo,"Running SMR throughput benchmarks")
	go test -run '^$$' -bench 'BenchmarkSMRThroughput' -benchmem ./...

# ------------------------------------------------------------------------------
# Clean
# ------------------------------------------------------------------------------

.PHONY: clean
clean: ## Remove build artifacts
	$(call echo,"Cleaning build artifacts")
	rm -rf $(BUILD_DIR)
	go clean -cache

# ------------------------------------------------------------------------------
# Development helpers
# ------------------------------------------------------------------------------

.PHONY: install-tools
install-tools: ## Install optional development tools (linters, etc.)
	$(call echo,"Installing development tools")
	go install honnef.co/go/tools/cmd/staticcheck@latest
	go install github.com/securego/gosec/v2/cmd/gosec@latest
	@echo "Install golangci-lint manually: https://golangci-lint.run/usage/install/"

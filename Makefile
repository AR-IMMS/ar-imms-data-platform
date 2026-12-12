# AR-IMMS Data Platform Makefile (cross-platform: Linux/macOS + Windows w/ Git Bash or cmd)

ifeq ($(OS),Windows_NT)
	EXE := .exe
else
	EXE :=
endif

ifneq ($(findstring cmd,$(SHELL)),)
	MKDIR_BIN := if not exist bin mkdir bin
	RM_DIR = if exist $(1) rmdir /s /q $(1)
	SET_NOCGO := set CGO_ENABLED=0&&
else
	MKDIR_BIN := mkdir -p bin
	RM_DIR = rm -rf $(1)
	SET_NOCGO := CGO_ENABLED=0
endif

ifeq ($(OS),Windows_NT)
	TEST_GO_CMD = cd go && $(SET_NOCGO) go test ./...
else
	TEST_GO_CMD = cd go && go test -race ./...
endif

DP_BIN := bin/dp$(EXE)
DATA_ROOT ?= .local-data
FIXTURE_DIR ?= testdata/fixtures/run-fixture-01
RUN_ID ?= run-fixture-01
SYNTH_RUN_ID ?= run-synth-01

.PHONY: help build validate test-go test-go-race test-go-short py-sync test-py lint-arch run-local run-local-p2 replay-normalize check clean

help:
	@echo "AR-IMMS Data Platform - Available targets:"
	@echo "  make build             Build CGO-free Go binary to $(DP_BIN)"
	@echo "  make validate          Validate all YAML definitions against JSON schemas"
	@echo "  make test-go           Run all Go tests (uses -race on Linux/macOS; CGO-free on Windows)"
	@echo "  make test-go-race      Run Go tests with -race (requires gcc / CGO_ENABLED=1)"
	@echo "  make test-go-short     Run fast Go unit tests (-short)"
	@echo "  make py-sync           Install/sync Python uv environment"
	@echo "  make test-py           Run all Python tests (pytest)"
	@echo "  make lint-arch         Enforce Python anti-leakage import boundaries (import-linter)"
	@echo "  make run-local         Run Go L0+L1 ingestion pipeline on $(FIXTURE_DIR)"
	@echo "  make run-local-p2      Run Python synth + L2/L3a/L3b + quality gates on $(SYNTH_RUN_ID)"
	@echo "  make replay-normalize  Recompute L1 from L0 for $(RUN_ID) (0 upstream calls)"
	@echo "  make check             Combo: build + validate + test-go + test-py + lint-arch + run-local + run-local-p2"
	@echo "  make clean             Remove build artifacts (bin/) and local test data ($(DATA_ROOT))"

build:
	$(MKDIR_BIN)
	cd go && $(SET_NOCGO) go build -o ../$(DP_BIN) ./cmd/dp

validate: build
	$(DP_BIN) validate --definitions definitions --schemas schemas/definitions

test-go:
	$(TEST_GO_CMD)

test-go-race:
	cd go && go test -race ./...

test-go-short:
	cd go && $(SET_NOCGO) go test -short ./...

py-sync:
	cd python && uv sync

test-py:
	cd python && uv run pytest -v

lint-arch:
	cd python && uv run lint-imports

run-local: build
	$(DP_BIN) run-local --definitions definitions --schemas schemas/definitions --fixture $(FIXTURE_DIR) --data-root $(DATA_ROOT)

run-local-p2:
	cd python && uv run arimms-dp synth --data-root ../$(DATA_ROOT) --definitions ../definitions --schemas ../schemas/definitions --run-id $(SYNTH_RUN_ID)
	cd python && uv run arimms-dp run-local --data-root ../$(DATA_ROOT) --definitions ../definitions --schemas ../schemas/definitions --run-id $(SYNTH_RUN_ID)

replay-normalize: build
	$(DP_BIN) replay --from-stage normalize --local --run-id $(RUN_ID) --definitions definitions --schemas schemas/definitions --data-root $(DATA_ROOT)

check: build validate test-go test-py lint-arch run-local run-local-p2
	@echo "All Phase 1 + Phase 2 checks passed."

clean:
	$(call RM_DIR,bin)
	$(call RM_DIR,$(DATA_ROOT))

# AR-IMMS Data Platform & AI Runtime Makefile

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
	TEST_GO_CMD = cd ingestion && $(SET_NOCGO) go test ./...
else
	TEST_GO_CMD = cd ingestion && go test -race ./...
endif

SINK_BIN := bin/telemetry-sink$(EXE)
DATA_ROOT ?= .local-data
SYNTH_RUN_ID ?= run-synth-01
DATASET_ID ?= ds-synth-01
EVAL_ID ?= eval-synth-01
COMPACT_ARGS ?= --dry-run

.PHONY: help build-sink test-go test-py test-m1 test-p2 test-p3 test-p5 eval-snapshots fetch-subsets eval-real-subsets test-contracts export-schemas index-runbooks up-qdrant py-sync lint-arch run-agent run-sink compact-local compact-r2 run-local-p2 e2e-local up down check clean

help:
	@echo "AR-IMMS Data Platform & AI Runtime - Available targets:"
	@echo "  make build-sink   Build CGO-free Go telemetry-sink binary to $(SINK_BIN)"
	@echo "  make test-go      Run all Go ingestion tests"
	@echo "  make py-sync      Install/sync Python dev environment via uv"
	@echo "  make test-py      Run all Python tests (pytest)"
	@echo "  make test-m1      Run M1 Go + DuckDB contract + lint-arch tests"
	@echo "  make test-contracts Run versioned contracts/v1 invariant tests"
	@echo "  make test-p2      Run SnapshotBuilder and arimms_dp snapshot pipeline tests"
	@echo "  make test-p3      Run Qdrant hybrid RAG and LangGraph orchestrator tests"
	@echo "  make test-p5      Run Phase 5 flywheel, feature promotion, adapter, and eval tests"
	@echo "  make eval-snapshots Run unified snapshot eval across subset real datasets"
	@echo "  make fetch-subsets Download compact SMD/LogHub + live Prometheus Parquet subsets"
	@echo "  make eval-real-subsets Run snapshot eval over fetched real dataset subsets"
	@echo "  make index-runbooks Index definitions/runbooks into Qdrant (QDRANT_URL=http://127.0.0.1:6333)"
	@echo "  make up-qdrant    Start local Qdrant vector store via Compose"
	@echo "  make export-schemas Export v1 JSON Schemas (SCHEMA_OUT_DIR=../shared-docs/contracts/internal/ai-sre/v1)"
	@echo "  make lint-arch    Enforce 4-layer import-linter boundaries"
	@echo "  make run-agent    Start FastAPI ai-runtime locally on :8090"
	@echo "  make run-sink     Build and run telemetry-sink locally"
	@echo "  make compact-local Compact closed telemetry/v1 partitions on LocalFS (COMPACT_ARGS=--dry-run)"
	@echo "  make compact-r2    Compact closed telemetry/v1 partitions on R2 (COMPACT_ARGS=--dry-run)"
	@echo "  make e2e-local    Run offline synth + quality + dataset + evaluate"
	@echo "  make up           Start ai-runtime + telemetry-sink via Compose"
	@echo "  make down         Stop Compose services"
	@echo "  make check        Combo: build-sink + test-go + test-py + lint-arch + e2e-local"
	@echo "  make clean        Remove bin/ and $(DATA_ROOT)"

build-sink:
	$(MKDIR_BIN)
	cd ingestion && $(SET_NOCGO) go build -o ../$(SINK_BIN) ./cmd/telemetry-sink

test-go:
	$(TEST_GO_CMD)

py-sync:
	uv sync --group dev

test-py:
	uv run pytest -v

lint-arch:
	uv run lint-imports

test-m1: test-go lint-arch
	uv run pytest tests/test_m1_parquet_duckdb_contract.py -v

SCHEMA_OUT_DIR ?= ../shared-docs/contracts/internal/ai-sre/v1

test-contracts:
	uv run pytest tests/test_contracts_v1.py -v

test-p2: lint-arch
	uv run pytest tests/test_snapshot_builder.py tests/test_arimms_dp_snapshot_pipeline.py -v

QDRANT_URL ?= http://127.0.0.1:6333

test-p3: lint-arch
	uv run pytest tests/test_knowledge_qdrant.py tests/test_ai_runtime_orchestrator.py -v

test-p5: lint-arch
	uv run pytest tests/test_feedback_flywheel.py tests/test_feature_promotion.py tests/test_dataset_adapters.py tests/test_snapshot_eval_and_release.py -v

eval-snapshots:
	uv run arimms-dp eval-snapshots --data-root $(DATA_ROOT) --definitions definitions --release-id rel-local-eval

fetch-subsets:
	uv run python scripts/fetch_eval_subsets.py --data-root $(DATA_ROOT)

eval-real-subsets:
	uv run arimms-dp eval-snapshots --data-root $(DATA_ROOT) --definitions definitions --release-id rel-real-subsets --report-out eval-real-subsets-report.json --rcaeval-dir $(DATA_ROOT)/raw_datasets/rcaeval --smd-dir $(DATA_ROOT)/raw_datasets/smd --loghub-file $(DATA_ROOT)/raw_datasets/loghub/HDFS_2k.log --mlflow-uri sqlite:///$(DATA_ROOT)/mlflow.db

index-runbooks:
	uv run python -c "from pathlib import Path; from knowledge.indexer import KnowledgeIndexer; s = KnowledgeIndexer(qdrant_url='$(QDRANT_URL)').index_runbooks_dir(Path('definitions/runbooks')); print(s)"

up-qdrant:
	docker compose -f compose.yaml up -d qdrant

export-schemas:
	uv run python -c "from pathlib import Path; from contracts.compat import export_v1_json_schemas; print('\n'.join(str(p) for p in export_v1_json_schemas(Path('$(SCHEMA_OUT_DIR)'))))"

run-agent:
	uv run uvicorn snapshot_builder.server:app --host 0.0.0.0 --port 8090

run-sink: build-sink
	$(SINK_BIN)

compact-local:
	uv run python -m storage.compaction --mode local --data-root $(DATA_ROOT) $(COMPACT_ARGS)

compact-r2:
	uv run python -m storage.compaction --mode r2 $(COMPACT_ARGS)

run-local-p2:
	uv run arimms-dp synth --data-root $(DATA_ROOT) --definitions definitions --schemas schemas/definitions --run-id $(SYNTH_RUN_ID)
	uv run arimms-dp run-local --data-root $(DATA_ROOT) --definitions definitions --schemas schemas/definitions --run-id $(SYNTH_RUN_ID)

e2e-local: run-local-p2
	uv run arimms-dp dataset --data-root $(DATA_ROOT) --definitions definitions --schemas schemas/definitions --dataset-id $(DATASET_ID) --run-ids $(SYNTH_RUN_ID) --train-ratio 0.25
	uv run arimms-dp evaluate --data-root $(DATA_ROOT) --definitions definitions --schemas schemas/definitions --dataset-id $(DATASET_ID) --eval-id $(EVAL_ID)

up:
	docker compose -f compose.yaml up -d --build

down:
	docker compose -f compose.yaml down

check: build-sink test-go test-py lint-arch e2e-local
	@echo "All Go ingestion, Python, import-linter, and offline E2E checks passed."

clean:
	$(call RM_DIR,bin)
	$(call RM_DIR,$(DATA_ROOT))

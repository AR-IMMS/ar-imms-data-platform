# AR-IMMS Data Platform & AI Runtime

Downstream telemetry data platform, shared anomaly/RCA engine (`arimms_dp`), and read-only AI SRE runtime for the AR-IMMS Data Center maintenance ecosystem.

## What This Platform Does

The Data Platform and AI Runtime work together to help on-call Data Center engineers answer three operational questions with verifiable evidence:

1. **"What was abnormal before the incident?" (Retrospective Anomaly Detection):** On incident confirmation, scans a lookback window against a historical baseline (ignoring maintenance windows) and orders deviations chronologically by `onset_at` with `query_ref` links.
2. **"Where did it break, and why?" (Topology-Aware RCA):** Maps anomalies onto `core-backend`'s physical/logical Asset Graph (`Site -> Room -> Rack -> Node -> Workload`, `PDU`, `COOLING`) to rank the Top 2–3 root cause hypotheses.
3. **"What should I do next?" (Cited RAG & Verified Incident Memory):** Searches internal runbooks and human-verified past incidents in Qdrant (Hybrid BM25 + Vector) to produce a cited action checklist, abstaining (`insufficient_evidence`) when evidence is missing.

## End-to-End Architecture & 3 Ingestion Paths

Full architectural decision record: `ADR-0002: Data Platform, AI Runtime, Knowledge Flywheel & MLOps` in `docs/shared/architecture/adr-0002-data-platform-and-ai-runtime.md`.

```mermaid
flowchart LR
  AG["Agents"] --> OTEL["OTel Gateway (node_id)"]

  subgraph HOT["1. Telemetry Hot Path (24/7)"]
    LGTM[("LGTM (Prom / Loki / Tempo)")] --> GRAF["Grafana Alerting"]
    GRAF -->|"webhook"| CORE["core-backend"]
    CORE --> RESTATE["Restate"]
  end

  subgraph DATA["2. Telemetry Data Path (24/7)"]
    NATS["NATS JetStream"] --> SINK["Sink"]
    SINK --> PARQ[("Parquet (Zstd)")]
    PARQ --> DUCK["DuckDB (Eval & Lookback)"]
  end

  subgraph KNOW["3. Knowledge Path (On Verified Update)"]
    KSRC["Runbook + Verified Incidents"] --> IDX["Indexer"]
    IDX --> QD[("Qdrant (Hybrid BM25 + Vector)")]
  end

  subgraph AI["4. ai-runtime (On-Demand Read-Only AI)"]
    ORC["1. Orchestrator (LangGraph)"]
    INV["2. Investigation Agent"]
    RAG["3. RAG Agent"]
    VAL["4. Guardrail & Brief Builder"]

    ORC --> INV
    ORC --> RAG
    INV --> VAL
    RAG --> VAL
    VAL -.->|"missing evidence (max 2 rounds)"| ORC
  end

  subgraph DP["5. arimms_dp (Shared Anomaly & RCA - 6 blocks)"]
    ROUTER["1. Data Router & Asset-Aware Freshness"]
    P_MET["2. Metrics (15s + Z-Score / IForest)"]
    P_LOG["3. Logs (Drain3 + 60s/5m, 1s onset)"]
    P_TRC["4. Traces (Optional) & Change Events"]
    FUSE["5. Fusion: Timeline + Score [0,1] + Maint Filter"]
    RCA["6. Graph RCA Ranker (Topology + PageRank)"]

    ROUTER --> P_MET --> FUSE
    ROUTER --> P_LOG --> FUSE
    ROUTER -.-> P_TRC --> FUSE
    ROUTER -.->|"Maint Windows"| FUSE
    FUSE --> RCA
    ROUTER -.->|"Asset Graph"| RCA
  end

  subgraph MLOPS["6. Offline Eval & CI/CD (MLOps)"]
    GD[("Golden Dataset (Verified)")]
    EXP["Experiment & Eval Harness (AD / RCA / RAG)"]
    MLF["MLflow (Tracking & Registry)"]
    CICD["CI/CD Promote (Release Manifest)"]

    GD -.->|"golden labels & Q&A"| EXP
    EXP --> MLF --> CICD
  end

  OTEL --> LGTM
  OTEL --> NATS

  RESTATE -->|"async dispatch"| ORC
  LGTM -.->|"read-only"| INV
  DUCK -.->|"read-only"| INV
  QD -.->|"hybrid search"| RAG
  VAL -->|"IncidentBrief"| CORE

  INV -->|"Online: telemetry + graph + maint"| ROUTER
  RCA -->|"Online: Findings + RCA"| INV

  DUCK -->|"Offline: Parquet history"| ROUTER
  KSRC -.->|"verified cases"| GD
  RCA -->|"Offline: L3a Features + Scores"| EXP
  QD -->|"snapshots (runbooks@vX, incident_cases@vX)"| EXP
  CICD -.->|"ReleaseManifest (prod / shadow)"| ORC
```

### Key Design Highlights

- **Shared `arimms_dp` Engine (Online + Offline):** Separates `Metrics` (15s grid), `Logs` (Drain3 `sha256[:12]` over 60s/5m windows with 1s `onset_at`), and optional `Traces` (`not_applicable` for infra nodes without tracing), then merges them in `Fusion` with `[0, 1]` score normalization and unified `suppressed=maintenance` filtering before `Graph RCA`.
- **Two Separate Eval Inputs:** Anomaly/RCA experiments flow through `DuckDB + Golden Dataset -> arimms_dp -> Eval Harness`; RAG experiments consume immutable Qdrant snapshots (`runbooks@vX`, `incident_cases@vX`) directly.
- **Offline MLflow, Immutable `ReleaseManifest`:** `MLflow` stays strictly offline; `ai-runtime` loads an immutable `ReleaseManifest` (`production`/`shadow` alias) for zero-downtime promotion and instant rollback.
- **3-Layer Auditability:** Business/feedback audit in `core-backend` MongoDB (`audit_records`), runtime traces + `query_ref` in Tempo, and offline lineage in `_MANIFEST.json` / `DP_EVENTS` / `MLflow`.

## Repository Structure (Capability-First Layout)

Code is organized by functional boundary (matching ADR-0002) rather than by language or framework:

```text
ar-imms-data-platform/
├── Makefile                        # test-m1, build-sink, test-go, test-py, lint-arch, e2e-local, check
├── compose.yaml                    # Lean dev compose: ai-runtime (:8090) + telemetry-sink (:4318)
├── pyproject.toml                  # Split extras [runtime] / [eval] / dev + 4-layer import-linter
├── definitions/                    # Declarative YAML specs (No Feast) + definitions/logs/drain3.ini
├── schemas/                        # JSON Schemas for YAML definitions & Parquet tables
├── ingestion/                      # Go 1.26.11 (CGO-free, ~30 MB RAM): 24/7 Telemetry Data Path
│   ├── cmd/telemetry-sink/         # Binary: OTLP HTTP JSON bridge (:4318), PartitionBuffer, flush loop
│   ├── consumer/                   # NATS JetStream consumer + idempotent EnsureTopology (OTEL_TELEMETRY, DP_DLQ)
│   ├── normalize/                  # L1 v1 structs (MetricRecordV1, LogRecordV1), OTLP JSON decoder, Denylist
│   ├── parquet/                    # CGO-free Zstd Parquet writer/reader (parquet-go)
│   └── uploader/                   # LocalFS (atomic) + Cloudflare R2 S3-compatible uploader (aws-sdk-go-v2)
├── src/                            # Python src-layout (6 isolated packages)
│   ├── contracts/                  # Envelope, InvestigationRequest/Brief, ReleaseManifest (zero internal deps)
│   ├── storage/                    # LocalFSStore, R2Store, DuckDBReadOnlyClient, AlignedReader, GroundTruthReader
│   ├── arimms_dp/                  # 6-block engine: router, metrics/, logs/, traces_events/, fusion, rca/
│   ├── knowledge/                  # Qdrant Hybrid Search indexer, retriever, verified incident flywheel
│   ├── ai_runtime/                 # FastAPI (:8090, <512 MB RAM): orchestrator, agents, brief_builder
│   └── eval/                       # Offline CLI (arimms-dp), golden/, datasets/, harness/, mlflow_tracker, promote
├── deploy/docker/
│   ├── Dockerfile.agent            # Python 3.11-slim + uv sync --extra runtime --no-dev (:8090)
│   └── Dockerfile.sink             # Multi-stage golang:1.26.11-alpine -> alpine:3.21 (:4318)
└── tests/                          # Unit, anti-leakage, M1 Parquet/DuckDB contract & fixtures/
```

### Packaging & 4-Layer `import-linter` Guardrails
- **Memory-safe extras (`pyproject.toml`):** Production `ai-runtime` installs only `.[runtime]` (`fastapi`, `langgraph`, `qdrant-client`, `duckdb`, `drain3`, `pydantic`); heavy ML/eval libraries (`mlflow`, `scikit-learn`, `pandas`, `matplotlib`) stay isolated in `.[eval]`.
- **Enforced import boundaries (`make lint-arch`):**
  1. `contracts` cannot import any other internal package.
  2. `storage` cannot import `arimms_dp`, `knowledge`, `ai_runtime`, or `eval`.
  3. **Anti-leakage:** `arimms_dp`, `ai_runtime`, and `knowledge` can never import `eval` or `storage.gt_reader`.
  4. **Read-only AI boundary:** `ai_runtime` cannot import `storage.store`, `storage.manifest`, `storage.parquet_io`, or `storage.gt_reader`.

## Telemetry L1 v1 Contract (M1 — Cloud Verified) & Offline L1–L4 Layers

### Live Telemetry Data Path (`telemetry/v1/`)
- **Flow:** `Agents -> otlp-ingress (attaches node_id) -> otel-gateway (otlp_http encoding: json) -> telemetry-sink (:4318) -> NATS JetStream (OTEL_TELEMETRY / DP_DLQ) -> Parquet Zstd on R2 -> DuckDBReadOnlyClient`.
- **Partitioned R2 Paths (bucket `ar-imms`):**
  - `s3://ar-imms/telemetry/v1/metrics/dt=YYYY-MM-DD/part-<unix_ms>-<short_id>.parquet`
  - `s3://ar-imms/telemetry/v1/logs/dt=YYYY-MM-DD/part-<unix_ms>-<short_id>.parquet`
  - Daily compacted outputs: `compacted-<unix_ms>-<short_id>.parquet` (produced per closed UTC day `dt < today_utc` by `python -m storage.compaction`).
- **Contract Guarantees:**
  - **Strict Producer (`telemetry-sink`):** Rejects records missing `node_id` or valid `event_time_utc` to `DP_DLQ` (`dp.dlq.telemetry`) per resource (never drops valid sibling nodes in a batch). Preserves explicit `NULL`, separates `event_time_utc` from `ingested_time_utc` (`TIMESTAMP(MICROS, UTC)`), stores dynamic OTel labels in `MAP<STRING, STRING>`, and normalizes log `severity` to `DEBUG|INFO|WARN|ERROR|FATAL`.
  - **Tolerant Consumer (`DuckDBReadOnlyClient`):** Always reads with `read_parquet(..., union_by_name = true)` and explicit column projection (never `SELECT *`), enabling zero-downtime additive column evolution.

### Daily Compaction & Recommended R2 Lifecycle Rules
Keep `telemetry-sink` flushing small/safe in-memory batches (`10m` / `300k rows`), then compact closed UTC days (`dt < today_utc`) into a single sorted Zstd Parquet file per `(signal, dt)` to cut storage overhead and speed up DuckDB baseline scans:

```sh
# Dry-run on R2 (requires R2_* or TELEMETRY_R2_* env vars)
make compact-r2

# Execute compaction on closed UTC days (verifies row counts & remote size before deleting old parts)
make compact-r2 COMPACT_ARGS=""

# LocalFS compaction
make compact-local COMPACT_ARGS=""
```

Recommended Cloudflare R2 Lifecycle rules (configure on the bucket dashboard):
- `telemetry/v1/logs/` -> expire after **14–30 days** (logs carry text bodies and dominate raw storage).
- `telemetry/v1/metrics/` -> expire after **30–60 days** (supports multi-week baseline seasonality).
- `datasets/` & `golden/` -> **no TTL** (retain verified incident slices & evaluation sets indefinitely).

### Offline Evaluation Layers (L1–L4)
- **L1 Normalized (`normalized/`):** Long-format Zstd Parquet tables with `LeakageDenylist` applied.
- **L2 Aligned & Enriched (`aligned/`):** 15s UTC grid (`metrics`, `span_red`, `log_counts`, `availability`) + order-invariant Drain3 templates (`sha256[:12]`, config in `definitions/logs/drain3.ini`).
- **L3a Features (`features/`) & L3b Dual Labels (`labels/`):** Strictly causal trailing-window features built exclusively via `AlignedReader`, isolated from dual fault-window labels.
- **L4 Datasets & Evaluation (`datasets/`, `evaluations/`):** Grouped splits by `experiment_key`, pluggable AD/RCA baselines, and reproducible `report.json` / `report.md` + `quality.json`.

See [docs/DATA-CONTRACTS.md](docs/DATA-CONTRACTS.md) and [docs/adr/0003-cgo-free-go-parquet.md](docs/adr/0003-cgo-free-go-parquet.md).

## Delivery Milestones

| Milestone | Scope | Status |
| :--- | :--- | :--- |
| **M1** | Data Path (`OTel Gateway -> NATS -> Go telemetry-sink -> R2 Parquet Zstd -> DuckDB local`) + Automated GHCR CD | **Done (Verified on Cloud R2)** |
| **M2** | Alert fatigue reduction (`Incident Catalog`, `fingerprint` dedup, Maint Filter, Asset Graph correlator in `core-backend`) | Planned |
| **M3** | `arimms_dp` 6-block local engine (Z-score, Drain3 `save_state`/`match()`, Fusion, PageRank RCA) + Qdrant Hybrid Search | Planned |
| **M4** | Online `ai-runtime` (`:8090`) + Restate workflow (`120s/90s`) + Guardrail deterministic fallback | Planned |
| **M5** | Knowledge Flywheel (`Verified Incident -> Qdrant + Golden Set`), offline MLflow Eval & `ReleaseManifest` promotion | Planned |

## Quickstart

```sh
make help
make test-m1     # M1 check: Go ingestion tests + 4-layer import-linter + DuckDB contract/evolution/latency tests
make compact-r2  # Dry-run daily DuckDB compaction on closed telemetry/v1 R2 partitions
make build-sink  # Build CGO-free Go binary to bin/telemetry-sink
make lint-arch   # Enforce 4-layer Python import-linter contracts
make test-py     # Run full Python pytest suite
make e2e-local   # Offline synth -> L2/L3/L4 -> quality.json + AD/RCA evaluation report
make check       # Full combo: build-sink + test-go + test-py + lint-arch + e2e-local
```

### Querying Cloud R2 Locally (Read-Only Token)
```python
import os
from datetime import datetime, timedelta, timezone
from storage.duckdb_client import DuckDBReadOnlyClient
from storage.store import R2Config

client = DuckDBReadOnlyClient(
    r2_config=R2Config(
        endpoint=os.environ["R2_ENDPOINT"],
        bucket=os.environ["R2_BUCKET"],            # "ar-imms"
        access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        prefix="",
    )
)
end = datetime.now(timezone.utc)
rows = client.query_metrics_v1(node_id="node-07", start_utc=end - timedelta(hours=1), end_utc=end)
```

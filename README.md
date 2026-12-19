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

## Architecture & Layers (L0–L4)

- **L0 Raw (`raw/`):** Immutable, content-addressed query-result snapshots (`.json.gz` + SHA-256) and verbatim chaos files (`run.json`, `ground-truth.jsonl`, `events.jsonl`). Retains chaos-tooling telemetry for audit.
- **L1 Normalized (`normalized/`):** Long-format ZSTD Parquet tables (`metrics`, `logs`, `spans`, `ground_truth`, `fault_windows`, `gt_entities`, `events`, `topology_entities`, `topology_edges`) with `LeakageDenylist` applied.
- **L2 Aligned & Enriched (`aligned/`):** 15s UTC grid (`metrics`, `span_red`, `log_counts`, `availability`) with explicit `obs_state` (`observed | filled | gap | unsupported | not_applicable`), order-invariant Drain3 templates (`sha256[:12]`), and consolidated topology.
- **L3a Features (`features/`):** Declarative strictly causal trailing-window features built exclusively via `AlignedReader` (enforced by `import-linter`).
- **L3b Dual Labels (`labels/`):** Primary (`injected_at -> reverted_at`) and secondary (`effect_verified_at -> reverted_at + 60s`) windows, with `effect_not_verified` isolated as `eval_only_unverified`.
- **L4 Datasets & Evaluation (`datasets/`, `evaluations/`):** Grouped splits by `experiment_key`, pluggable AD (`robust_zscore`, `isolation_forest`) and RCA (`onset_magnitude`, `topology_pagerank`) baselines, and reproducible `report.json` / `report.md` + `quality.json`.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), [docs/DATA-CONTRACTS.md](docs/DATA-CONTRACTS.md), and [docs/RUNBOOK.md](docs/RUNBOOK.md).

## Quickstart

```sh
make help
make check       # Full combo: Go build + validate + Go tests + Python pytest + import-linter + e2e-local
make e2e-local   # Generates synthetic run, runs L0-L4 + quality.json + AD/RCA report.json/report.md + L0 replay
make e2e         # Validates Compose stacks + tests live NATS JetStream provisioning (requires Docker)
make up-obs      # Starts Compose attached to ar-imms_observability network
```

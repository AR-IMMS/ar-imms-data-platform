# AR-IMMS Data Platform

Independent downstream data platform for the AR-IMMS observability (`Prometheus`, `Loki`, `Tempo`) and chaos-engineering (`chaos-runner`) stack.

## Architecture & Layers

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

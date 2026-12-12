# AR-IMMS Data Platform

Independent downstream data platform for the AR-IMMS observability (`Prometheus`, `Loki`, `Tempo`) and chaos-engineering (`chaos-runner`) stack.

## Overview

- **L0 Raw (`raw/`):** Immutable, content-addressed query-result snapshots (`.json.gz` + SHA-256) and verbatim chaos files (`run.json`, `ground-truth.jsonl`, `events.jsonl`). Preserves all upstream telemetry including chaos tooling signals for audit.
- **L1 Normalized (`normalized/`):** Long-format ZSTD Parquet tables (`metrics`, `logs`, `spans`, `ground_truth`, `fault_windows`, `gt_entities`, `events`, `topology_entities`, `topology_edges`) with `LeakageDenylist` applied.
- **L2–L4 (Phase 2 & 3):** Time-aligned grids (`obs_state` + availability), topology/Drain3 enrichment, versioned feature & dual-window label sets, grouped dataset splits, and reproducible AD/RCA evaluation reports.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) and [docs/DATA-CONTRACTS.md](docs/DATA-CONTRACTS.md) for full specifications.

## Quickstart (Phase 1 — Go Ingestion & Storage Backbone)

```sh
make help
make check             # build + validate + test-go + run-local on fixture
make replay-normalize  # recompute L1 from L0 with 0 upstream calls
```

Or run `dp` directly:

```sh
cd go
go run ./cmd/dp validate --definitions ../definitions --schemas ../schemas/definitions
go run ./cmd/dp run-local --definitions ../definitions --schemas ../schemas/definitions --fixture ../testdata/fixtures/run-fixture-01 --data-root ../.local-data
go run ./cmd/dp replay --from-stage normalize --local --run-id run-fixture-01 --definitions ../definitions --schemas ../schemas/definitions --data-root ../.local-data
```

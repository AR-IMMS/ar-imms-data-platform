# Phase 5 Live End-to-End Verification Report

**Date:** 2026-12-21  
**Stack:** Local Docker Qdrant (`qdrant/qdrant:v1.13.6` at `http://127.0.0.1:6333`), live Gemini 2.5 Flash (`GEMINI_API_KEY` supplied ephemerally via env; never stored), offline SQLite MLflow (`mlflow==3.18.2`), `LocalFSStore`.  
**Runner:** Ephemeral scratch script (`e2e_phase5.py`), exit code `0`, total eval latency `7.36s`.

> **Note:** No real `value`-column `telemetry/v1` Parquet file existed in `.local-data/`, so the `live_r2` adapter exercised a healthy baseline Parquet fixture (`minimal_healthy_parquet`). All 4-edge topology graphs strictly exclude `PDU` and `powered_by`.

## Summary Metrics

| Metric | Result | Gate |
| --- | --- | --- |
| `cases_evaluated` | `7` (`rcaeval` x3, `smd` x2, `loghub` x1, `live_r2` x1) | — |
| `feature_set_hash` | `cf49c64f05687523` | deterministic |
| `event_f1` (precision / recall) | `1.0` (`1.0` / `1.0`) | `>= 0.80` |
| `normal_false_alarm_rate` | `0.0` | `<= 0.0` |
| `rca_top1` / `rca_top3` / `rca_mrr` | `1.0` / `1.0` / `1.0` | `>= 0.50` / `>= 0.75` |
| `citation_groundedness` | `1.0` | `>= 1.0` |
| `abstain_accuracy` | `1.0` | `>= 1.0` |
| `degraded_fallback_rate` | `1.0` | `>= 1.0` |
| **`gate_passed`** | **`true`** (`failures=[]`) | `true` |

## Per-Case Results

| Snapshot ID | Dataset | Normal? | Brief Status | Anomaly? | Findings | Top Hypothesis | RCA Rank |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `snap-rcaeval-001` | `rcaeval` | No | `ok` | Yes | 2 | `workload:paymentservice` | 1 |
| `snap-rcaeval-002` | `rcaeval` | No | `ok` | Yes | 2 | `workload:cartservice` | 1 |
| `snap-rcaeval-003` | `rcaeval` | No | `ok` | Yes | 2 | `workload:checkoutservice` | 1 |
| `snap-smd-001` | `smd` | No | `ok` | Yes | 1 | `asset:srv-smd-1-1` | 1 |
| `snap-smd-002` | `smd` | Yes | `abstain` | No | 0 | `null` | — |
| `snap-loghub-001` | `loghub` | No | `ok` | Yes | 1 | `workload:hdfs-namenode` | 1 |
| `snap-live-r2-normal-001` | `live_r2` | Yes | `abstain` | No | 0 | `null` | — |

## Knowledge, MLflow, Release & Flywheel Checks

- **Qdrant runbooks indexed:** `32` chunks, snapshot `runbooks-1834541875711035-2026-12-20-17-51-17.snapshot`.
- **Offline SQLite MLflow:** Logged run `7752d2912980484383a63fb07fc39d87` under experiment `arimms-phase5-live-e2e`.
- **`ReleaseManifestV1` promote & rollback:** Promoted `rel-p5-live-v1` -> `rel-p5-live-v2` on `production`, verified alias resolved `rel-p5-live-v2`, rolled back atomically to `rel-p5-live-v1`.
- **Live Qdrant feedback flywheel** (isolated test collection `incident_cases_e2e_p5`, deleted after check):
  - Unverified (`wrong_rca`, `verified_by_engineer=false`): `indexed=false` (rejected from Qdrant, drift counter incremented).
  - Verified (`accurate`, `verified_by_engineer=true`): `indexed=true`, retrieved `["inc-e2e-verified-crac"]` via hybrid search with `asset_type="cooling"`.
  - Drift counters: `{"accurate": 1, "false_positive": 0, "wrong_rca": 1, "unhelpful_checklist": 0, "verified_total": 1, "unverified_total": 1, "indexed_total": 1}`.

## Known Non-Blocking Observation

- `qdrant-client==1.20.1` emits a minor-version compatibility warning against server `qdrant/qdrant:v1.13.6`. All indexing, hybrid RRF search, snapshot creation, and collection cleanup succeeded without error.

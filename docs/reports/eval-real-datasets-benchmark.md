# Real Dataset Subset Evaluation Benchmark Report

**Date:** 2026-12-21  
**MLflow Run ID:** `b929f4d84d28427d88cda2d9499f4f88` (offline SQLite `.local-data/mlflow.db`)  
**Feature Set Hash:** `cf49c64f05687523`  
**Command:** `uv run arimms-dp eval-snapshots --data-root .local-data --definitions definitions --release-id rel-real-subsets --report-out eval-real-subsets-report.json --smd-dir .local-data/raw_datasets/smd --loghub-file .local-data/raw_datasets/loghub/HDFS_2k.log --mlflow-uri sqlite:///.local-data/mlflow.db`

## Dataset Sources

| Dataset | Source | Downloaded Size | Status |
| --- | --- | --- | --- |
| **SMD** | `NetManAIOps/OmniAnomaly` (`machine-1-1`, `machine-1-2`) | `10,080` rows x 3 splits each (7 days @ 1m) | Real data |
| **LogHub** | `logpai/loghub` (`HDFS_2k.log`, `BGL_2k.log`) | `2,000` lines each | Real data |
| **Live Prometheus** | Running `ar-imms-prometheus-1` (`up` range 1h) | `122` metric rows | Real local telemetry |
| **RCAEval** | `phamquiluan/RCAEval` GitHub `/contents/data` | `HTTP 404` (externally hosted archive) | Built-in 3-case subset used |

## Honest Benchmark Metrics (No LLM Key — Deterministic Engine)

| Metric | Result | Gate Threshold | Status |
| --- | --- | --- | --- |
| `event_f1` | `0.6667` (`P=0.60`, `R=0.75`) | `>= 0.70` | **FAIL** |
| `normal_false_alarm_rate` | `0.6667` (2/3 normal cases) | `<= 0.25` | **FAIL** |
| `rca_top1` | `0.75` (3/4 labeled cases) | `>= 0.60` | PASS |
| `rca_top3` | `0.75` | `>= 0.80` | **FAIL** |
| `rca_mrr` | `0.75` | — | Info |
| `citation_groundedness` | `1.0` | `>= 0.90` | PASS |
| `abstain_accuracy` | `0.3333` (1/3 normal cases) | `>= 0.50` | **FAIL** |
| `degraded_fallback_rate` | `1.0` | `>= 1.0` | PASS |
| **`gate_passed`** | **`false`** (`EXIT=1`, promotion blocked as expected) | `true` | Correctly blocked |

## Per-Case Diagnosis

| Snapshot ID | Dataset | Labeled Normal? | Predicted Anomaly | Findings | Top Hypothesis | Root-Cause Finding |
| --- | --- | --- | --- | --- | --- | --- |
| `snap-rcaeval-001` | `rcaeval` (built-in) | No | Yes | 2 | `workload:paymentservice` | Rank #1 |
| `snap-rcaeval-002` | `rcaeval` (built-in) | No | Yes | 2 | `workload:cartservice` | Rank #1 |
| `snap-rcaeval-003` | `rcaeval` (built-in) | No | Yes | 2 | `workload:checkoutservice` | Rank #1 |
| `snap-smd-001` | `smd` (real `machine-1-1`) | Yes (first 200 rows) | Yes (FP) | 1 | `asset:srv-smd-1-1` | Distribution shift between `train`[:200] and `test`[:200] triggers `z >= 3.5` on `smd_dim_0` |
| `snap-smd-002` | `smd` (real `machine-1-2`) | Yes (first 200 rows) | Yes (FP) | 1 | `asset:srv-smd-1-2` | Same `train` vs `test` baseline drift without per-window calibration |
| `snap-loghub-001` | `loghub` (real `HDFS_2k.log`) | No | No (FN) | 0 | `null` | First 200 lines of `HDFS_2k.log` are mostly `INFO`; Drain3 burst detector needs fault-window slicing around actual `WARN`/`ERROR` lines |
| `snap-live-r2-normal-001` | `live_r2` (real Prometheus) | Yes | No | 0 | `null` | Clean `abstain`, zero false alarms |

## Key Engineering Takeaways (Why Real Benchmarks Matter)

1. **The release gate worked as designed:** Unlike synthetic sanity checks (`1.0` across all metrics), real public traces immediately exposed calibration and window-slicing gaps and blocked promotion (`EXIT=1`).
2. **SMD tuning needed:** Replace naive single-feature `smd_dim_0` first-200-row slicing with multi-window anomaly/normal slicing aligned to `test_label` transitions and evaluate adaptive/multi-dimensional detectors (`IForest` / `z_threshold` tuning).
3. **LogHub slicing needed:** Scan `HDFS_2k.log` / `BGL_2k.log` for genuine `ERROR`/`FATAL`/`WARN` clusters rather than truncating at line 200.
4. **RCAEval acquisition:** Wire direct Zenodo/Figshare subset archive download (outside GitHub `/contents/data`) when running extended offline benchmarks.

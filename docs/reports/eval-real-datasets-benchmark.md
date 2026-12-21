# Real Dataset Subset Evaluation Benchmark Report

**Date:** 2026-12-21  
**MLflow Run ID:** `ad6001cd51e3405d9e57b562a1910178` (offline SQLite `.local-data/mlflow.db`)  
**Feature Spec / Hash:** `v1.2` / `473faa3a25455c9a` (`max(1.4826*MAD, IQR/1.349, 0.75*std, 1e-3)` + `min_consecutive_breaches=2`)  
**Commands:**
```bash
uv run python scripts/fetch_eval_subsets.py --data-root .local-data --max-rcaeval-cases 30
uv run arimms-dp eval-snapshots --data-root .local-data --definitions definitions \
  --release-id rel-real-subsets --report-out eval-real-subsets-report.json \
  --rcaeval-dir .local-data/raw_datasets/rcaeval --smd-dir .local-data/raw_datasets/smd \
  --loghub-file .local-data/raw_datasets/loghub/HDFS_2k.log \
  --mlflow-uri sqlite:///.local-data/mlflow.db
```

## 1. Dataset Sources (All 4 Real Public/Local Sources)

| Dataset | Source | Downloaded / Evaluated Size | Status |
| --- | --- | --- | --- |
| **RCAEval** | Hugging Face `phamquiluan/RCAEval` (`re1ob_*` & `re2ob_*` Parquet) | **30 real fault cases** (`6.39 MB`, 7 services × 5 fault types: `cpu`, `delay`, `disk`, `loss`, `mem`) | Real data |
| **SMD** | `NetManAIOps/OmniAnomaly` (`machine-1-1`, `machine-1-2`) | `10,080` rows × 3 splits each (7 days @ 1m; 13 uniform dims `range(0, 38, 3)`): 2 normal + 1 real anomaly window | Real data |
| **LogHub** | `logpai/loghub` (`HDFS_2k.log`, `BGL_2k.log`) | `2,000` lines each (evaluated `HDFS_2k.log`, `EXCEPTION`/`ERROR`/`FATAL`/`FAIL` mapped to `error`) | Real data |
| **Live Prometheus** | Local `ar-imms-prometheus-1` (`up`, 1h range) | `122` metric rows (`telemetry/v1/live-prom/part-000.parquet`) | Real local telemetry |

**Total cases evaluated:** `35` (`32` anomaly + `3` normal).

## 2. Before vs After Metrics (No LLM Key — Deterministic Engine)

| Metric | Previous (`v1.1`, 7 cases, no HF RCAEval) | Current (`v1.2`, 35 real cases) | Gate Threshold | Status |
| --- | --- | --- | --- | --- |
| `event_f1` | `0.6667` | **`0.9697`** (`P=0.9412`, `R=1.0000`) | `>= 0.70` | **PASS** |
| `event_recall` | `0.7500` | **`1.0000`** (`32/32` anomalies detected) | — | Improved |
| `normal_false_alarm_rate` | `0.6667` (`2/3`) | `0.6667` (`2/3`) | `<= 0.25` | FAIL |
| `rca_top1` | `0.7500` (`3/4`, synthetic RCAEval) | `0.2188` (`7/32`, 30 real RCAEval) | `>= 0.60` | FAIL |
| `rca_top3` | `0.7500` (`3/4`, synthetic RCAEval) | `0.5625` (`18/32`, 30 real RCAEval) | `>= 0.80` | FAIL |
| `rca_mrr` | `0.7500` | `0.3698` | — | Info |
| `citation_groundedness` | `1.0000` | **`1.0000`** | `>= 0.90` | **PASS** |
| `abstain_accuracy` | `0.3333` (`1/3`) | `0.3333` (`1/3`) | `>= 0.50` | FAIL |
| `degraded_fallback_rate` | `1.0000` | **`1.0000`** | `>= 1.00` | **PASS** |
| **`gate_passed`** | `false` (`EXIT=1`) | **`false` (`EXIT=1`, honestly blocked)** | `true` | Correctly blocked |

## 3. Breakdown by Dataset & Fault Type

### By Dataset

| Dataset | Anomaly Cases | Detected | RCA Top-1 | RCA Top-3 | Normal Cases | Normal FP |
| --- | --- | --- | --- | --- | --- | --- |
| **RCAEval (HF real)** | `30` | **`30/30`** | `5/30` (`0.17`) | `16/30` (`0.53`) | `0` | — |
| **SMD (real)** | `1` (`snap-smd-003`) | **`1/1`** | **`1/1`** | **`1/1`** | `2` | `2/2` |
| **LogHub (real `HDFS_2k`)** | `1` (`snap-loghub-001`) | **`1/1`** | **`1/1`** | **`1/1`** | `0` | — |
| **Live Prometheus** | `0` | — | — | — | `1` | **`0/1` (abstain)** |

### RCAEval by Fault Type (`n=30`)

| Fault Type | Cases | Detected | Top-1 | Top-3 |
| --- | --- | --- | --- | --- |
| `cpu` | `7` | `7/7` | `2/7` (`0.29`) | **`5/7` (`0.71`)** |
| `loss` | `7` | `7/7` | `0/7` (`0.00`) | `4/7` (`0.57`) |
| `mem` | `2` | `2/2` | `0/2` (`0.00`) | `1/2` (`0.50`) |
| `delay` | `7` | `7/7` | `2/7` (`0.29`) | `3/7` (`0.43`) |
| `disk` | `7` | `7/7` | `1/7` (`0.14`) | `3/7` (`0.43`) |

## 4. Honest Root-Cause Analysis & Remaining Trade-Offs

1. **What worked immediately:**
   - **RCAEval HF Parquet integration:** Zero 404s; `30` diverse real cases downloaded in `6.39 MB`, `30/30` anomalies detected (`event_recall = 1.0`, `event_f1 = 0.9697`).
   - **LogHub `EXCEPTION` normalization:** Fixed the prior false negative; `HDFS_2k.log` now detects the DataNode exception burst and ranks `workload:hdfs-namenode` at **Rank #1**.
   - **MAD=0 collapse eliminated on `smd_dim_0`:** With `v1.2` (`max(1.4826*MAD, IQR/1.349, 0.75*std, 1e-3)` + `min_consecutive_breaches=2`) and full-train baseline sampling, **`smd_dim_0` produced zero false alarms** on both `snap-smd-001` and `snap-smd-002`, while the real `machine-1-2` anomaly (`snap-smd-003`) hit `z=91.93` (`dim_9`) and `z=63.25` (`dim_12`) at **Rank #1**.

2. **Why SMD normal cases still triggered FP (`2/3`):**
   - Expanding evaluation from `dim_0` to 13 uniform channels exposed genuine **cross-week regime drift** in SMD between `train` and `test` days (e.g., `snap-smd-001` normal: `smd_dim_24` shifts `0.0117 → 0.0794` (`z=16.19`), `smd_dim_21` shifts `0.0318 → 0.1464` (`z=13.38`); `snap-smd-002` normal: `smd_dim_15` hits `z=17.17` vs `snap-smd-003` real anomaly `z=91.93`).
   - Static multi-day `train` baselines cannot absorb multi-week drift under univariate Z-score testing without rolling `T - 24h` baselines (which production LGTM provides) or multivariate/drift-aware detectors (`IForest`, online quantile recalibration).

3. **Why RCAEval `rca_top1 = 0.17` (`top3 = 0.53`):**
   - **Shared-host PageRank bias in enrichment topology:** `18/30` cases returned `asset:srv-rcaeval-03` as Top-1 because `configs/topology_enrichment.yaml` collocated **7 Online Boutique services** (`adservice`, `currencyservice`, `emailservice`, `productcatalogservice`, `shippingservice`, `redis`, `redis-cart`) onto that single synthetic host, causing the PageRank ancestor bonus to outrank the true faulty workload (which still landed at Rank #2–#3 in `adservice_mem`, `currencyservice_cpu`, `productcatalogservice_disk/loss`, `emailservice_cpu/loss`).
   - **Next engineering lever:** Model 1-host-per-service (or service-vs-host fault attribution calibration + multi-metric onset weighting for `delay`/`loss`/`disk`) and replace static SMD `train` slicing with rolling `T - 24h` baseline comparison or multivariate scoring.

4. **Gate integrity:** Release Gate rightly returned **`gate_passed=false` (`EXIT=1`)**, refusing promotion without any cherry-picking, metric hardcoding, or ground-truth leakage.

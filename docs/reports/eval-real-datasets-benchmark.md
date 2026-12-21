# Real Dataset Subset Evaluation Benchmark Report

**Date:** 2026-12-21  
**MLflow Run ID:** `7a6449004a45464192cbbe47a437968c` (offline SQLite `.local-data/mlruns/mlflow.db`)  
**Feature Spec / Hash:** `v1.6` / `d70e78807bb1ddcd` (MAD/IQR/`winsorized 0.75*std [p01,p99]` + pure asymmetric `p99`/`p01` tail floor with divisor `2.326` — no `np.max`/`np.min` — `min_consecutive_breaches=2` + onset-decay causal `TopologyPageRankRanker` consuming structured `causal_z` + zero-lookahead pre-fault log & trace baselines anchored to `t_true_start_ms` + full scoring/RCA hyperparameter hashing)  
**Command:**
```bash
uv run arimms-dp eval-snapshots --data-root .local-data \
  --rcaeval-dir .local-data/raw_datasets/rcaeval --max-rcaeval-cases 500 \
  --smd-dir .local-data/raw_datasets/smd \
  --loghub-file .local-data/raw_datasets/loghub/HDFS_2k.log \
  --parquet-prefix telemetry/v1 \
  --release-id rel-real-v1.6-p0-clean \
  --report-out eval-real-report.json \
  --mlflow-uri file:///.local-data/mlruns
```

## 1. Dataset Sources (`499` Real Cases — `live_r2` Honestly Skipped)

| Dataset | Source | Evaluated Scope | Status |
| --- | --- | --- | --- |
| **RCAEval (metrics + logs)** | Hugging Face `phamquiluan/RCAEval` (6 suites: `re1ob`, `re2ob`, `re3ob`, `re1ss`, `re2ss`, `re3ss`) | **`490` real fault cases** (`221.97 MB`, `245` Online Boutique + `245` Sock Shop) | Real data |
| **RCAEval (traces slice)** | Hugging Face `phamquiluan/RCAEval` (`re2ob_*` `delay`/`loss` `traces.parquet`) | **`9` full 3-modality cases** (`80.49 MB <= 85 MB` cap) | Real data |
| **SMD** | `NetManAIOps/OmniAnomaly` (`machine-1-1`, `machine-1-2`) | **7 rolling prior-24h normal windows** + **1 real anomaly window**, 13 uniform dims `range(0, 38, 3)` | Real data |
| **LogHub** | `logpai/loghub` (`HDFS_2k.log`, `BGL_2k.log`) | `1` real DataNode exception burst (`snap-loghub-001`) | Real data |
| **Live Prometheus (`live_r2`)** | Local `ar-imms-prometheus-1` (`up`, ~1h range) | **Skipped (`0` cases)** — lacks genuine `>= 18h` separated prior-day history; self-shifted baseline removed | Honestly excluded |

**Total cases evaluated:** **`499`** (`492` anomaly + `7` normal).

## 2. Progression Across All 7 Benchmark Runs (No LLM / Qdrant — Deterministic Engine)

| Metric | Run 1 (`v1.1`, 7) | Run 2 (`v1.2`, 35) | Run 3 (`v1.2`, 495) | Run 4 (`v1.3`, 500) | Run 5 (`v1.4`, 500) | Run 6 (`v1.5`, 500) | **Run 7 (`v1.6`, 499 post-P0)** | Gate | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `event_f1` | `0.6667` | `0.9697` | `0.9980` | `0.9980` | `0.9980` | `0.9980` | **`0.9980`** (`p=0.9960, r=1.0000`) | `>= 0.70` | **PASS** |
| `normal_false_alarm_rate` | `0.6667` | `0.6667` | `0.6667` | `0.2500` | `0.2500` | `0.2500` (`2/8`*) | **`0.2857` (`2/7` SMD)** | `<= 0.25` | **FAIL** |
| `abstain_accuracy` | `0.3333` | `0.3333` | `0.3333` | `0.7500` | `0.7500` | `0.7500` (`6/8`*) | **`0.7143` (`5/7` SMD)** | `>= 0.50` | **PASS** |
| `manifest_integrity_rate` | — | — | — | — | — | — | **`1.0000`** | — | **PASS** |
| `citation_groundedness` | `1.0000`* | `1.0000`* | `1.0000`* | `1.0000`* | `1.0000`* | `1.0000`* | **`N/A`** (`null`, no RAG/LLM) | `>= 0.90` | Skipped |
| `degraded_fallback_rate` | `1.0000` | `1.0000` | `1.0000` | `1.0000` | `1.0000` | `1.0000` | **`1.0000`** | `>= 1.00` | **PASS** |
| `rca_top3` | `0.7500` | `0.5625` | `0.4085` | `0.7439` | `0.8049` | `0.8069` | **`0.8232`** (`+1.63 pts` vs `v1.5`) | `>= 0.80` | **PASS** |
| `rca_mrr` | `0.7500` | `0.3698` | `0.3072` | `0.5339` | `0.5864` | `0.5881` | **`0.6169`** (`+0.0288` vs `v1.5`) | — | Improved |
| `rca_top1` | `0.7500` | `0.2188` | `0.2317` | `0.3720` | `0.4146` | `0.4167` | **`0.4573`** (`+4.06 pts` vs `v1.5`) | `>= 0.60` | **FAIL** |
| **`gate_passed`** | `false` | `false` | `false` | `false` | `false` | `false` (`6/7`) | **`false` (`EXIT=1`)** | `true` | Honestly blocked |

*\*Prior runs (`v1.1`–`v1.5`) included the now-removed `live_r2.py` self-shifted baseline (`2/8` instead of honest `2/7`) and reported `manifest.json` SHA checks under `citation_groundedness=1.0`.*

## 3. Per-Dataset Breakdown (`v1.6`, `499` Cases)

| Dataset | Cases | Normal | Normal FP | RCA Cases | Top-1 | Top-3 |
| --- | --- | --- | --- | --- | --- | --- |
| `rcaeval` | `490` | `0` | `0` | `490` | **`223` (`45.51%`)** | **`403` (`82.24%`)** |
| `smd` | `8` | `7` | `2` (`28.57%`) | `1` | `1` (`100%`) | `1` (`100%`) |
| `loghub` | `1` | `0` | `0` | `1` | `1` (`100%`) | `1` (`100%`) |
| **Total** | **`499`** | **`7`** | **`2` (`28.57%`)** | **`492`** | **`225` (`45.73%`)** | **`405` (`82.32%`)** |

## 4. Honest Observations & Remaining Gaps

1. **Removing non-robust outlier inflation & lookahead improved real RCA:** Replacing `np.max`/`np.min` tail floors + raw `np.std` with pure `[p01, p99]` quantiles (`divisor=2.326`) + winsorized `std`, anchoring logs/traces strictly to `t_true_start_ms`, and consuming structured `causal_z` raised RCAEval Top-1 from **`203 → 223` (`+20` cases, `+4.06 pts` overall)** and Top-3 from **`395 → 403` (`+8` cases, `+1.63 pts` overall)** with zero regression on `event_f1=0.9980`.
2. **Honest FPR exposure:** Excluding the 1h `live_r2` Parquet slice (lacking `>= 18h` prior-day baseline) leaves `7` real SMD normal windows, giving **`normal_false_alarm_rate = 0.2857 (2/7)`** — honestly failing the `<= 0.25` gate until more real independent normal windows (`>= 50–100`) are collected across multi-day telemetry and additional SMD machines.
3. **Honest RAG/LLM metric separation:** Deterministic CLI runs (`retriever=None, llm=None`) now report **`manifest_integrity_rate = 1.0000`** and **`citation_groundedness = N/A (null)`**, eliminating the misleading `1.0` tautology.
4. **Gate status:** **`gate_passed = false` (`EXIT=1`)** with two explicit failures: `normal_false_alarm_rate=0.2857 > 0.25` and `rca_top1=0.4573 < 0.60`.

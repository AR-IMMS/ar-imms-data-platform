# Real Dataset Subset Evaluation Benchmark Report

**Date:** 2026-12-21  
**MLflow Run ID:** `b3b24971b22a44a1a11989cd7224ff46` (offline SQLite `.local-data/mlflow.db`)  
**Feature Spec / Hash:** `v1.4` / `7ba9410730940647` (MAD/IQR/`0.75*std` + asymmetric `p99`/`p01` tail floor when `>= 30` samples + `min_consecutive_breaches=2` + onset-decay causal `TopologyPageRankRanker` + **pre-fault log baseline suppression `min_burst_multiplier=2.0`**)  
**Command:**
```bash
uv run arimms-dp eval-snapshots --data-root .local-data --definitions definitions \
  --release-id rel-real-subsets-v14 --report-out eval-real-subsets-report.json \
  --rcaeval-dir .local-data/raw_datasets/rcaeval --smd-dir .local-data/raw_datasets/smd \
  --loghub-file .local-data/raw_datasets/loghub/HDFS_2k.log \
  --mlflow-uri sqlite:///.local-data/mlflow.db
```

## 1. Dataset Sources (All 4 Real Public/Local Sources — `500` Cases)

| Dataset | Source | Evaluated Scope | Status |
| --- | --- | --- | --- |
| **RCAEval** | Hugging Face `phamquiluan/RCAEval` (6 suites: `re1ob`, `re2ob`, `re3ob`, `re1ss`, `re2ss`, `re3ss`, fair per-service pre/post `logs.parquet` sampling) | **`490` real fault cases** (`221.97 MB`, `245` Online Boutique + `245` Sock Shop) | Real data |
| **SMD** | `NetManAIOps/OmniAnomaly` (`machine-1-1`, `machine-1-2`) | **7 rolling prior-24h normal windows** + **1 real anomaly window**, 13 uniform dims `range(0, 38, 3)` | Real data |
| **LogHub** | `logpai/loghub` (`HDFS_2k.log`, `BGL_2k.log`) | `1` real DataNode exception burst (`snap-loghub-001`) | Real data |
| **Live Prometheus** | Local `ar-imms-prometheus-1` (`up`, 1h range) | `1` real normal window (`122` metric rows) | Real local telemetry |

**Total cases evaluated:** **`500`** (`492` anomaly + `8` normal) in `1m26s`.

## 2. Progression Across All 5 Benchmark Runs (No LLM Key — Deterministic Engine)

| Metric | Run 1 (`v1.1`, 7) | Run 2 (`v1.2`, 35) | Run 3 (`v1.2`, 495) | Run 4 (`v1.3`, 500) | **Run 5 (`v1.4`, 500)** | Gate | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `event_f1` | `0.6667` | `0.9697` | `0.9980` | `0.9980` | **`0.9980`** (`492/492` recall) | `>= 0.70` | **PASS** |
| `normal_false_alarm_rate` | `0.6667` | `0.6667` | `0.6667` | `0.2500` | **`0.2500` (`2/8`)** | `<= 0.25` | **PASS** |
| `abstain_accuracy` | `0.3333` | `0.3333` | `0.3333` | `0.7500` | **`0.7500` (`6/8`)** | `>= 0.50` | **PASS** |
| `citation_groundedness` | `1.0000` | `1.0000` | `1.0000` | `1.0000` | **`1.0000`** | `>= 0.90` | **PASS** |
| `degraded_fallback_rate` | `1.0000` | `1.0000` | `1.0000` | `1.0000` | **`1.0000`** | `>= 1.00` | **PASS** |
| `rca_top3` | `0.7500` (synth) | `0.5625` | `0.4085` | `0.7439` | **`0.8049` (`+39.6 pts`)** | `>= 0.80` | **PASS** |
| `rca_mrr` | `0.7500` | `0.3698` | `0.3072` | `0.5339` | **`0.5864` (`+27.9 pts`)** | — | Improved |
| `rca_top1` | `0.7500` (synth) | `0.2188` | `0.2317` | `0.3720` | **`0.4146` (`+18.3 pts`)** | `>= 0.60` | FAIL |
| **`gate_passed`** | `false` | `false` | `false` | `false` (`5/7`) | **`false` (`6/7` gates PASS, `EXIT=1`)** | `true` | Honestly blocked |

## 3. Detailed Breakdown (`n=500`)

### By System / Dataset

| Slice | Cases | Top-1 | Top-3 | Normal FP |
| --- | --- | --- | --- | --- |
| **Online Boutique (`re1ob`+`re2ob`+`re3ob`)** | `245` | **`146/245` (`59.6%`)** | **`220/245` (`89.8%`)** | — |
| **Sock Shop (`re1ss`+`re2ss`+`re3ss`)** | `245` | **`56/245` (`22.9%`)** | **`174/245` (`71.0%`)** | — |
| **SMD (`machine-1-1` normal)** | `4` | — | — | **`0/4` (`abstain`)** |
| **SMD (`machine-1-2` normal)** | `3` | — | — | `2/3` (`1–2` mild findings) |
| **SMD (`machine-1-2` anomaly)** | `1` | **`1/1` (Rank #1)** | **`1/1`** | — |
| **LogHub (`HDFS_2k.log`)** | `1` | **`1/1` (Rank #1)** | **`1/1`** | — |
| **Live Prometheus** | `1` | — | — | **`0/1` (`abstain`)** |

### RCAEval by Suite (`n=490`)

| Suite | System | Modalities | Cases | Top-1 (Run 4 → Run 5) | Top-3 (Run 4 → Run 5) |
| --- | --- | --- | --- | --- | --- |
| `re1ob` | Online Boutique | metrics | `125` | `53.6%` → `53.6%` | `83.2%` → `83.2%` |
| `re2ob` | Online Boutique | metrics + logs | `90` | `66.7%` → **`66.7%`** | `95.6%` → **`95.6%`** |
| `re3ob` | Online Boutique | metrics + logs | `30` | `63.3%` → **`63.3%`** | `100.0%` → **`100.0%`** |
| `re1ss` | Sock Shop | metrics | `125` | `27.2%` → `27.2%` | `73.6%` → `73.6%` |
| `re2ss` | Sock Shop | metrics + logs | `90` | `0.0%` → **`21.1%`** | `46.7%` → **`76.7%` (`+30.0 pts`)** |
| `re3ss` | Sock Shop | metrics + logs | `30` | `3.3%` → **`10.0%`** | `33.3%` → **`43.3%` (`+10.0 pts`)** |

### RCAEval by Fault Type (`n=490`)

| Fault Type | Cases | Top-1 | Top-3 |
| --- | --- | --- | --- |
| `f5` | `6` | **`83.3%`** | **`100.0%`** |
| `f2` | `6` | `16.7%` | **`100.0%`** |
| `mem` | `80` | `53.7%` | **`91.2%`** |
| `cpu` | `80` | **`57.5%`** | **`90.0%`** |
| `socket` | `30` | `46.7%` | **`90.0%`** |
| `disk` | `80` | `37.5%` | **`81.2%`** |
| `delay` | `80` | `30.0%` | `73.8%` |
| `f1` | `19` | `36.8%` | `73.7%` |
| `loss` | `80` | `28.7%` | `68.8%` |
| `f3` | `16` | `43.8%` | `62.5%` |
| `f4` | `13` | `15.4%` | `53.8%` |

## 4. Key Engineering Impact

1. **Chronic background log suppression worked exactly as designed:**
   - Top-1 false attributions on `workload:queue-master` plummeted from **`125/245` → `22/245` (`−82.4%`)**, cleanly distributing Sock Shop predictions across real services (`carts: 51`, `payment: 27`, `catalogue-db: 24`, `catalogue: 23`, `queue-master: 22`, `user: 21`, `carts-db: 19`, `front-end: 14`).
   - `re2ss` Top-3 surged **`46.7% → 76.7%`**, pushing overall **`rca_top3` across `500` real cases to `80.49%` (`PASS >= 0.80`)**.
2. **Remaining single gap (`rca_top1 = 0.4146` vs `0.60`):**
   - Online Boutique is already right at the threshold (`59.6%` Top-1, `89.8%` Top-3).
   - Network-level faults (`delay`: `30.0%`, `loss`: `28.7%`) and Sock Shop `re3ss` (`10.0%` Top-1) remain inherently harder without **distributed trace span critical-path data** (`traces.parquet`, intentionally excluded from the lightweight 222 MB subset).
   - No dataset-specific tuning or cherry-picking was applied; `6/7` Release Gates now PASS cleanly on 500 real cases.

# Real Dataset Subset Evaluation Benchmark Report

**Date:** 2026-12-21  
**MLflow Run ID:** `dca978c380ef4b58be9d7dcb16135865` (offline SQLite `.local-data/mlflow.db`)  
**Feature Spec / Hash:** `v1.5` / `cd802a6ceafb649b` (MAD/IQR/`0.75*std` + asymmetric `p99`/`p01` tail floor when `>= 30` samples + `min_consecutive_breaches=2` + onset-decay causal `TopologyPageRankRanker` + pre-fault log baseline `min_burst_multiplier=2.0` + **self-time & pre-fault trace anomaly scoring `trace_self_time_z_threshold=3.5`**)  
**Commands:**
```bash
uv run python scripts/fetch_eval_subsets.py --data-root .local-data --max-rcaeval-cases 500 --max-rcaeval-mb 250 --max-trace-mb 85 --max-trace-cases 15
uv run arimms-dp eval-snapshots --data-root .local-data --definitions definitions \
  --release-id rel-real-subsets-v15 --report-out eval-real-subsets-report.json \
  --rcaeval-dir .local-data/raw_datasets/rcaeval --smd-dir .local-data/raw_datasets/smd \
  --loghub-file .local-data/raw_datasets/loghub/HDFS_2k.log \
  --mlflow-uri sqlite:///.local-data/mlflow.db
```

## 1. Dataset Sources (All 4 Real Public/Local Sources — `500` Cases + `80.49 MB` Traces)

| Dataset | Source | Evaluated Scope | Status |
| --- | --- | --- | --- |
| **RCAEval (metrics + logs)** | Hugging Face `phamquiluan/RCAEval` (6 suites: `re1ob`, `re2ob`, `re3ob`, `re1ss`, `re2ss`, `re3ss`) | **`490` real fault cases** (`221.97 MB`, `245` Online Boutique + `245` Sock Shop) | Real data |
| **RCAEval (traces slice)** | Hugging Face `phamquiluan/RCAEval` (`re2ob_*` `delay`/`loss` `traces.parquet`) | **`9` full 3-modality cases** (`80.49 MB <= 85 MB` cap; `1,154–1,675` spans/case after fair per-service sampling, `missing_sources=[]`) | Real data |
| **SMD** | `NetManAIOps/OmniAnomaly` (`machine-1-1`, `machine-1-2`) | **7 rolling prior-24h normal windows** + **1 real anomaly window**, 13 uniform dims `range(0, 38, 3)` | Real data |
| **LogHub** | `logpai/loghub` (`HDFS_2k.log`, `BGL_2k.log`) | `1` real DataNode exception burst (`snap-loghub-001`) | Real data |
| **Live Prometheus** | Local `ar-imms-prometheus-1` (`up`, 1h range) | `1` real normal window (`122` metric rows) | Real local telemetry |

**Total cases evaluated:** **`500`** (`492` anomaly + `8` normal).

## 2. Progression Across All 6 Benchmark Runs (No LLM Key — Deterministic Engine)

| Metric | Run 1 (`v1.1`, 7) | Run 2 (`v1.2`, 35) | Run 3 (`v1.2`, 495) | Run 4 (`v1.3`, 500) | Run 5 (`v1.4`, 500) | **Run 6 (`v1.5`, 500 + traces)** | Gate | Status |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `event_f1` | `0.6667` | `0.9697` | `0.9980` | `0.9980` | `0.9980` | **`0.9980`** (`492/492` recall) | `>= 0.70` | **PASS** |
| `normal_false_alarm_rate` | `0.6667` | `0.6667` | `0.6667` | `0.2500` | `0.2500` | **`0.2500` (`2/8`)** | `<= 0.25` | **PASS** |
| `abstain_accuracy` | `0.3333` | `0.3333` | `0.3333` | `0.7500` | `0.7500` | **`0.7500` (`6/8`)** | `>= 0.50` | **PASS** |
| `citation_groundedness` | `1.0000` | `1.0000` | `1.0000` | `1.0000` | `1.0000` | **`1.0000`** | `>= 0.90` | **PASS** |
| `degraded_fallback_rate` | `1.0000` | `1.0000` | `1.0000` | `1.0000` | `1.0000` | **`1.0000`** | `>= 1.00` | **PASS** |
| `rca_top3` | `0.7500` (synth) | `0.5625` | `0.4085` | `0.7439` | `0.8049` | **`0.8069`** (`+39.8 pts` vs Run 3) | `>= 0.80` | **PASS** |
| `rca_mrr` | `0.7500` | `0.3698` | `0.3072` | `0.5339` | `0.5864` | **`0.5881`** | — | Improved |
| `rca_top1` | `0.7500` (synth) | `0.2188` | `0.2317` | `0.3720` | `0.4146` | **`0.4167`** | `>= 0.60` | FAIL |
| **`gate_passed`** | `false` | `false` | `false` | `false` (`5/7`) | `false` (`6/7`) | **`false` (`6/7` gates PASS, `EXIT=1`)** | `true` | Honestly blocked |

## 3. Multimodal Trace Slice (`metrics + logs + traces + 4-edge topology`, `n=9`)

- **Summary:** **`top1 = 5/9 (55.6%)`**, **`top3 = 9/9 (100.0%)`**, `missing_sources = []`.

| Case | Spans Loaded | Trace Findings | RCA Rank | Top-1 Hypothesis | Trace Finding Assets |
| --- | --- | --- | --- | --- | --- |
| `re2ob_checkoutservice_delay_1` | `1,675` | `1` | `3` | `workload:emailservice` | `workload:checkoutservice` |
| `re2ob_checkoutservice_loss_1` | `1,514` | `1` | **`1`** | `workload:checkoutservice` | `workload:checkoutservice` |
| `re2ob_currencyservice_delay_1` | `1,618` | `1` | `2` | `workload:checkoutservice` | `workload:checkoutservice` |
| `re2ob_currencyservice_loss_1` | `1,279` | `2` | **`1`** | `workload:currencyservice` | `workload:checkoutservice` (×2) |
| `re2ob_emailservice_delay_1` | `1,639` | `1` | **`1`** | `workload:emailservice` | `workload:checkoutservice` |
| `re2ob_emailservice_loss_1` | `1,582` | `0` | `2` | `workload:recommendationservice` | — |
| `re2ob_productcatalogservice_delay_1` | `1,499` | `2` | **`1`** | `workload:productcatalogservice` | `workload:checkoutservice`, `workload:recommendationservice` |
| `re2ob_productcatalogservice_loss_1` | `1,154` | `2` | **`1`** | `workload:productcatalogservice` | `workload:recommendationservice`, `workload:checkoutservice` |
| `re2ob_recommendationservice_delay_1` | `1,617` | `1` | `2` | `workload:currencyservice` | `workload:recommendationservice` |

## 4. Honest Observations & Next Trade-Offs

1. **Multimodal end-to-end verified on real data:** All 3 telemetry modalities (`metrics`, `logs`, `traces`) plus the 4-edge topology now execute end-to-end in the shared `arimms_dp` engine, achieving **`9/9 (100%)` Top-3** and **`5/9 (55.6%)` Top-1** on the hardest `re2ob` `delay`/`loss` cases while nudging the full `500`-case benchmark up (`rca_top1: 0.4146 → 0.4167`, `rca_top3: 0.8049 → 0.8069`, `rca_mrr: 0.5864 → 0.5881`).
2. **Real span-attribution nuance uncovered:** In `re2ob` `traces.parquet`, client-side gRPC wait time is sometimes recorded on the caller (`checkoutservice`/`recommendationservice`) without a matching child span in the same trace tree, so `self_duration_ms` can attribute downstream network loss/delay wait time back onto the calling RPC span (e.g., `re2ob_currencyservice_delay_1`).
3. **Overall gate status:** **`6/7` Release Gates PASS** on `500` real cases (`event_f1=0.9980`, `normal_false_alarm_rate=0.2500`, `abstain_accuracy=0.7500`, `citation_groundedness=1.0000`, `degraded_fallback_rate=1.0000`, `rca_top3=0.8069`). Sole remaining gap is `rca_top1=0.4167` vs `0.60`.

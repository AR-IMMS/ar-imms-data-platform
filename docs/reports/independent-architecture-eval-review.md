# Independent Technical Audit — `ar-imms-data-platform`

**Reviewer Role:** Principal SRE / ML Systems Reviewer  
**Scope:** Read-only audit of `d:\Code\Projects\ar-imms\ar-imms-data-platform` (HEAD `ecd2e63`, Feature Spec `v1.5` / `cd802a6ceafb649b`)  
**Standard:** Candid, zero-flattery, evidence-cited from source code, git diffs, and `.local-data/eval-real-subsets-report.json`.

---

## Executive Summary

The platform has genuinely solid architectural foundations: strict v1 contracts, SHA-256-verified immutable snapshots, zero `PDU`/`powered_by` contamination, zero DuckDB on the online hot path, and a shared `run_arimms_dp` / `run_investigation` entrypoint. **However, it is NOT production-ready.** The audit uncovered three severe defects that directly undermine both benchmark credibility and live detection behavior:

1. **A tautological self-baseline in `live_r2.py`** compares `metrics_meso` against a copy of itself shifted `-24h`, inflating the normal denominator from `7` to `8` and turning a **failing** `normal_false_alarm_rate` (`2/7 = 28.57% > 0.25`) into a **passing** `2/8 = 25.00%`.
2. **A hard online/offline parity break in traces and logs:** `TempoReadOnlyClient` fetches `/api/search` root trace summaries only, and `TraceSpanRow.to_dict()` **drops `span_id`, `parent_span_id`, and `self_duration_ms`**—meaning online production cannot execute the `v1.5` self-time trace scorer validated offline. Similarly, `LokiReadOnlyClient` defaults unlabeled streams to `severity="INFO"` (silently dropped by `score_snapshot_logs`), whereas offline adapters force `severity="error"` via keyword matching.
3. **Future-looking/non-robust heuristics and benchmark blind spots:** `other_span_ms` in the log scorer and `split_ts = 0.45` in the trace scorer use future timestamps inside the combined window; the metric tail floor uses non-robust `np.max`/`np.min` (creating a 24-hour alert-suppression blind spot after any baseline outlier); and the 500-case eval harness disables RAG/LLM (`retriever=None, llm=None`), skips `build_v2()`, excludes Train Ticket (`re*tt`), and reports tautological `citation_groundedness=1.0`.

**Verdict:** **Demo: Conditional Go** · **Production: No-Go**

---

## 1. Anti-Overfitting & Anti-Leakage

### 1.1 Commit-by-Commit Audit (`v1.1` → `v1.5`)

| Change (Commit) | Mechanism | Assessment & Magic Constants |
| --- | --- | --- |
| **`v1.2`** (`c4f618a`) | Multi-estimator dispersion floor `max(1.4826*MAD, IQR/1.349, 0.75*std, 1e-3)` + `min_consecutive_breaches=2` in `src/arimms_dp/metrics/snapshot_scorer.py:108-172` | **Reasonable, minor magic constants.** Prevents `MAD==0` collapse on quantized metrics and suppresses 1-sample glitches. However, `0.75 * sigma_std` is unmotivated relative to Gaussian equivalence (`1.0 * std`), and `is_drift` hardcodes `0.35 * eff_scale` (`line 147`) **outside** `SNAPSHOT_FEATURE_SPEC` (`lines 19-37`), so changing it does not mutate `feature_set_hash`. Note `first_breach_ts` is retroactively assigned to `run_start_ts` (`line 163`), which is valid for batch snapshots but adds 1-step confirm delay in streaming. |
| **`v1.3` RCA** (`b776c57`) | `damping`: `0.65 → 0.60`; `self_retention`: `0.5 → 1.5`; `causal_slack_ms=30_000`; `up_scale`: `1.0 → 2.5`; `run_w`: `0.75/0.35 → 0.60/0.15` (`src/arimms_dp/rca/pagerank.py:28-130`); `decay_ms=90_000`, `corroboration=0.15` (`onset_ranking.py:10-39`); `_finding_causal_strength = log1p(min(z, 200))` (`pipeline.py:20-33`) | **Heavy heuristic tuning + brittle coupling.** Six coupled magic constants (`0.60`, `1.5`, `30_000`, `2.5`, `0.60/0.15`, `90_000`) were tuned directly on the 490-case RCAEval benchmark to push `rca_top3` from `0.4085 → 0.7439` and `rca_top1` from `0.2317 → 0.3720` with **no held-out split**. Worse: `pipeline.py:20-33` extracts `z` by **regex parsing** free-text `finding.deviation` (`_Z_RE = re.compile(r"z=...")`). Log findings emit no `z=` token (`logs/snapshot_scorer.py:132`), capping them at `score * 3.0 ≤ 3.0`, whereas metric/trace findings reach `log1p(200) = 5.3033`—an arbitrary modality imbalance. Also, `calls`/`depends_on` propagation is gated on `dst in effective_active` (`pagerank.py:104`), completely blocking PageRank from naming a silent/uninstrumented failing dependency as root cause, while `cooled_by` (`lines 114-116`) has **no** active or timestamp gate. |
| **`v1.3` Tail Floor** (`cb6c158`) | When `arr.size >= 30`: `tail_hi = max(p99 - median, 0.75 * (max - median)) / 2.576`; symmetric `tail_lo` (`metrics/snapshot_scorer.py:118-124`) | **Non-robust production hazard.** Using `np.max(arr)` and `np.min(arr)` destroys breakdown resistance. Combined with `z_threshold=3.5`, a new fault must exceed `median + 1.0190 * (max - median)` (or `median + 1.3587 * (p99 - median)`) to fire. **A single transient spike or unresolved incident in yesterday's T-24h window inflates `tail_hi` and blinds anomaly detection for the next 24 hours.** Also, `2.576` is the two-sided 99% quantile ($\Phi^{-1}(0.995)$), not the one-sided 99th percentile (`2.326`). Neither `0.75` nor `30` nor `2.576` is documented as derived from validation data; `0.75` is omitted from `SNAPSHOT_FEATURE_SPEC`. |
| **`v1.4` Logs** (`4dbb986`) | Pre-fault log baseline suppression with `min_burst_multiplier=2.0`, `burst_window_s=60`, `baseline_window_s=300`, `min_error_count=3` (`logs/snapshot_scorer.py:22-143`) | **Lookahead risk + global Drain3.** When the peak burst sits within the first 60s (`pre_span_ms < burst_ms`), lines `109-115` compute `other_span_ms = total_span_ms - burst_ms` and `other_hits = len(ts_list) - best_count`—explicitly **looking into the future** after the burst to build its baseline. If an incident starts at minute 0 and persists across the window, `other_hits` contains the incident itself and suppresses the alert. Also, `mine_templates_invariant` (`line 64`) fits Drain3 over the entire batch (pre+post) before scoring. |
| **`v1.5` Traces** (`9263ead`) | `self_duration_ms` + `split_ts = global_min_ts + int(0.45 * (global_max_ts - global_min_ts))` when span width `>= 120_000 ms`; `len(pre) >= 5 and len(active) >= 5`; `active_p95 >= max(30.0, 2.0 * base_p95)`; `err_z = (active_err_rate - pre_err_rate) / max(0.01, pre_err_rate)` (`traces_events/snapshot_scorer.py:76-150`) | **Direct window-layout overfitting + lookahead.** `split_ts = 0.45` over the **combined** pre+post window (`global_min_ts`/`global_max_ts`) assumes the fault starts near the midpoint—directly mirroring `rcaeval.py:302-304` (`[inject_s - 300, inject_s + 300]`, fault at 50%) and `horizons.py:108-111`. In real production, an early-onset fault contaminates `pre`; a late-firing alert shifts the fault past 50%; and `err_z` explodes up to the `200.0` cap whenever `pre_err_rate == 0` (e.g., `6%` active error rate produces `z=6.0`, `50%` produces `z=50.0` solely via the arbitrary `0.01` floor). |

### 1.2 Adapter & Evaluation Leakage Findings

- **CRITICAL — Tautological self-baseline in `src/eval/datasets/adapters/live_r2.py:73`:**
  ```python
  macro_rows = [{**r, "ts_ms": max(0, r["ts_ms"] - _DAY_MS)} for r in metrics_rows]
  ```
  `snap-live-r2-normal-001` literally compares `metrics_meso` **against itself**. Every Z-score is identically `0.0`, guaranteeing a false-negative-free "pass" on the normal check while artificially raising the normal denominator from `7` to `8`.
- **Oracle-anchored windows & synthetic log sentinels in `src/eval/datasets/adapters/rcaeval.py`:**
  - Uses ground-truth `inject_time.txt` (`lines 90-102`) to carve a clean 28-minute pre-fault `macro` slice (`[inject_s - 1800, inject_s - 120]`), unlike production's noisy T-24h diurnal baseline.
  - Injects **synthetic sentinel rows** (`asset_ref: "system:log-horizon"`, `body: "horizon start/end anchor"`, `lines 248-271`) strictly to pin `global_min_ts`/`global_max_ts` inside `score_snapshot_logs`. Real Loki data has no such anchors—sparse services will collapse `pre_span_ms` and trigger the future-looking `other_span_ms` branch.
  - Uses `inject_s` to partition `pre` vs `post` before computing `stride = max(1, max(len(pre_list), len(post_list)) // max(1, max_per_service_phase))` (`lines 244, 365`). Using a single common stride *does* preserve the `post/pre` ratio (good), though the partitioning itself depends on `inject_time.txt`.
- **Clean-baseline selection in `src/eval/datasets/adapters/smd.py:119-127, 187-195`:**
  - Uses `test_label` to ensure **both** `win_s:win_e` and the prior 24h `base_s:base_e` are 100% anomaly-free (`if any(labels[win_s:win_e]) or any(labels[base_s:base_e]): continue`). Real production T-24h baselines are not filtered by future/oracle labels.
  - Only the **first** labeled anomaly segment per machine (`a0 = labels.index(1)`) is emitted, yielding just `1` SMD anomaly case across 2 machines × 7 days.
- **Untracked hyperparameters in `SNAPSHOT_FEATURE_SPEC` (`metrics/snapshot_scorer.py:19-37`):**
  - `feature_set_hash` fails to capture `0.35` drift slope factor, `0.75` max/min tail factor, `tail_aware_min_samples` usage vs code literal `30`, all PageRank weights/damping/`causal_slack_ms`, `onset_ranking` decay/corroboration, `pipeline.py` `200.0` z-cap, log `burst_window_s`/`baseline_window_s`/`min_error_count`, and trace `0.45`/`120_000`/`30.0`/`2.0`. Two materially different engines can share the same `feature_set_hash`.

---

## 2. Architecture & Source-of-Truth Parity

### 2.1 Online vs. Offline Execution Path

- **Shared engine core (Verified PASS):** Both Online (`ai_runtime/investigation_agent.py:14` → `run_arimms_dp`) and Offline Eval (`eval/harness/snapshot_eval.py:131` → `run_investigation` → `run_arimms_dp`) execute the exact same 6-block pipeline function.
- **Severe telemetry/adapter parity breaks (FAIL):**
  1. **Traces self-time break (`src/snapshot_builder/clients/base.py:73-83` + `tempo.py:50-77` vs `schemas.py:34-45`):** `TRACES_SNAPSHOT_SCHEMA` defines `span_id`, `parent_span_id`, and `self_duration_ms`, and offline `rcaeval.py:315-355` populates all three from full span trees. **Online `TempoReadOnlyClient.fetch_traces()` only hits `/api/search` (trace root summaries) and `TraceSpanRow.to_dict()` omits all three fields** (PyArrow silently fills them with `None`, verified via execution: `{'span_id': None, 'parent_span_id': None, 'self_duration_ms': None}`). Online trace scoring therefore degrades to inclusive root-service latency—the exact attribution problem `v1.5` claimed to solve.
  2. **Logs severity break (`src/snapshot_builder/clients/loki.py:71` vs `logs/snapshot_scorer.py:59` vs `rcaeval.py:222,229` & `loghub.py:55-58`):** `score_snapshot_logs` drops everything except `severity in {"ERROR", "FATAL"}`. Online `LokiReadOnlyClient` defaults missing `severity`/`level` stream labels to `"INFO"`, silently dropping unstructured error logs; offline adapters scan message bodies for keywords and **force** `severity="error"`. Also, `LokiReadOnlyClient` queries `direction="forward"` with `limit=1000`, so a chatty 10-minute window truncates *before* a late burst.
  3. **Round-2 expansion untested offline (`src/eval/harness/snapshot_eval.py:40-45`):** `_StaticSnapshotProvider.build_v2()` simply returns `(base, self._data)`.
  4. **Live Docker E2E did not exercise LGTM telemetry ingestion (`docs/reports/e2e-live-docker-fullstack.md:37-39`):** The recorded manifest had `missing_sources=["metrics_meso","metrics_macro_baseline","logs_micro","traces_micro"]` and returned `status="abstain"`.
  5. **Hardcoded freshness lag (`src/arimms_dp/pipeline.py:73-75`):** Passes `lag_s=0.0` whenever *any* row exists for an asset, never checking staleness against `t_true_start_ms`. A 59-minute-stale stream reports `status="ok", lag_seconds=0.0`.

### 2.2 Architectural Invariants Check

| Invariant | Status | Evidence |
| --- | --- | --- |
| **No `PDU` / `powered_by` in active DP, RCA, YAML, snapshots** | **PASS** | Full grep across `src/` and `configs/` found only defensive rejections (`contracts/v1/snapshot.py:41-44`, `snapshot_builder/builder.py:71`, `arimms_dp/rca/pagerank.py:53,96`), comments, and LLM prompt prohibitions (`ai_runtime/llm.py:121`). |
| **No `duckdb` on online hot path** | **PASS (with footnote)** | `snapshot_builder`, `ai_runtime`, `knowledge`, `arimms_dp/pipeline.py`, and all snapshot scorers have zero `duckdb` imports. **Footnote:** Legacy offline modules *inside* `arimms_dp` (`logs/runner.py:13`, `metrics/aligner.py:13`, `metrics/grid.py:4`) import `open_duckdb` from `storage.parquet_io`, and `duckdb>=1.1.0` sits in core `[project].dependencies` (`pyproject.toml:11`) so it is still installed in the runtime Docker image (`Dockerfile.agent:7`). |
| **No `sys.path` / `importlib` / `__import__` bypasses** | **PASS** | Zero matches in `src/`. |
| **`import-linter` contracts airtight?** | **PARTIAL / LOOPHOLES** | `pyproject.toml:77-126` leaves notable gaps: (a) the `ai_runtime` read-only storage contract (`lines 116-126`) forbids `storage.{store,compaction,manifest,parquet_io,gt_reader}` but **omits `storage.duckdb_client`, `storage.aligned_reader`, `storage.config_loader`, `storage.layout`, and `storage.__init__`** (which re-exports `DuckDBReadOnlyClient` at `storage/__init__.py:2`); (b) nothing forbids `snapshot_builder` or `arimms_dp` from importing `storage.duckdb_client` or `storage.parquet_io`; (c) no layering contract forbids `arimms_dp → knowledge`, `arimms_dp → snapshot_builder`, `knowledge → ai_runtime`, or `snapshot_builder → ai_runtime`. |
| **Production wiring (`server.py`, `provider.py`, `Dockerfile.agent`)** | **PARTIAL (REAL, WITH GAPS)** | `deploy/docker/Dockerfile.agent:15` genuinely launches `snapshot_builder.server:app`; `ar-imms-infra/deploy/compose.yaml:225-227` injects `PROMETHEUS_URL`, `LOKI_URL`, `TEMPO_URL`; `provider.py:46-51` wires real `PrometheusReadOnlyClient`, `LokiReadOnlyClient`, `TempoReadOnlyClient`, and `R2Store`/`LocalFSStore`. **Gaps:** (1) `EventsQueryClient` has **zero concrete implementation** (`events_client=None` in `provider.py:46-51`); (2) `SnapshotBuilder._capture_*` (`builder.py:319,343,367,389`) swallows all exceptions silently without logging; (3) `_verify_dispatch_token` (`ai_runtime/app.py:32-35`) **fails open** when `SRE_AGENT_DISPATCH_TOKEN` is unset/empty, contradicting the "fail-closed" claim in `PROGRESS.md:41` and `e2e-live-docker-fullstack.md:32`; (4) `to_core_investigation_callback` (`ai_runtime/app.py:125-126`) hardcodes `prompt_tokens: 0, completion_tokens: 0`. |

---

## 3. Benchmark Honesty & Blind Spots

Re-computed directly from `.local-data/eval-real-subsets-report.json`:
- `cases_evaluated=500` (`490` RCAEval + `8` SMD + `1` LogHub + `1` Live R2)
- `event_f1=0.998` (`precision=0.996`, `recall=1.0`), `rca_top1=0.4167`, `rca_top3=0.8069`, `rca_mrr=0.5881`
- `normal_false_alarm_rate=0.25` (`2/8`), `abstain_accuracy=0.75` (`6/8`), `citation_groundedness=1.0`, `degraded_fallback_rate=1.0`
- `gate_passed=False`, `gate_failures=['rca_top1=0.4167 < 0.6']`
- Per-dataset RCA: `rcaeval` (`n=490`): `top1=203 (0.4143)`, `top3=395 (0.8061)`, `miss=95`; `smd` (`n=1`): `top1=1/1`; `loghub` (`n=1`): `top1=1/1`.

**These numbers are NOT defensible as production readiness evidence before a rigorous review board:**

1. **`normal_false_alarm_rate=0.2500` is an artifact of `live_r2.py:73` + tiny `n`:**
   - The 2 false positives are `snap-smd-005` (`findings=1`) and `snap-smd-006` (`findings=2`).
   - Removing the tautological self-shifted `snap-live-r2-normal-001` leaves **`2/7 = 28.57%` FAIL** against `<= 0.25` (Wilson 95% CI: **`[8.2%, 64.1%]`**). Even at `2/8`, the Wilson 95% CI spans **`[7.2%, 59.1%]`**—nowhere near statistical proof of a `≤ 25%` FPR.
2. **Severe dataset imbalance (`98.0%` RCAEval):**
   - `490` RCAEval vs `1` SMD anomaly vs `1` LogHub vs `1` Prometheus. `event_f1=0.9980` is almost entirely `492/492` recall on pre-injected RCAEval fault windows whose `metrics_meso` spans `[inject-120, inject+600]`.
3. **LogHub is effectively synthetic on identity and time:**
   - `loghub.py:61-65` assigns every line to a single fabricated asset (`workload:hdfs-namenode`) with synthetic 1-second timestamps (`_BASE_TS_MS + i * 1000`), making `rca_top1=1/1` trivial.
4. **Train Ticket (`re*tt`) is completely excluded:**
   - `scripts/fetch_eval_subsets.py:69` hardcodes `RCAEVAL_SUITES = ("re1ob_", "re2ob_", "re3ob_", "re1ss_", "re2ss_", "re3ss_")`, omitting RCAEval's hardest microservice benchmark.
5. **RAG & LLM are completely absent in the 500-case eval:**
   - `eval/cli.py:117` calls `evaluate_golden_snapshots` with `retriever=None, llm=None`.
   - `citation_groundedness=1.0` (`snapshot_eval.py:153-158`) only checks `manifest.json` + non-empty `sha256`, which `brief_builder.py:32-41` attaches **unconditionally**—it is a guaranteed `1.0` tautology.
   - `abstain_accuracy=0.75` collapses identically to `1 - normal_false_alarm_rate` when `retriever=None`.
   - `degraded_fallback_rate=1.0` is checked literally **once** (`if not gt.is_normal_case and degraded_checked == 0`, `snapshot_eval.py:179`).
6. **Trace-slice selection bias (`n=9`):**
   - Covers only `re2ob` `delay`/`loss` (`9` cases, zero `re2ss`, zero `re3*`, zero normal trace cases). Even there, the report candidly notes caller-side gRPC wait time mis-attribution (`eval-real-datasets-benchmark.md:61`), e.g. `re2ob_currencyservice_delay_1` flagging `checkoutservice` instead of `currencyservice`.
7. **Honest credit where due:** The benchmark report *does* keep `gate_passed=False` (`EXIT=1`) rather than lowering `min_rca_top1=0.60`, and documents the `re2ob` span-attribution limitation and Qdrant version mismatch (`1.20.1` vs `1.16.3`).

---

## 4. Overall Verdict & Top 3 Risks

### Verdict
- **Controlled Internal Demo:** **Conditional Go** — Acceptable *only* if explicitly framed as a deterministic prototype with `rca_top1=41.7%` (failing gate), `live_r2` excluded from FPR claims, and LLM/RAG evaluated separately.
- **Production Deployment:** **No-Go** — Unacceptable false-alarm confidence interval, live LGTM trace/log parity breaks, silent exception swallowing, and fail-open auth fallback.

### Top 3 Highest-Severity Risks (Fix Next)

#### 1. Tautological Benchmark Gates Masking Real False-Alarm Rate & Unmeasured RAG/LLM Quality
- **Files:** `src/eval/datasets/adapters/live_r2.py:73`, `src/eval/harness/snapshot_eval.py:40-45, 152-189`, `src/eval/cli.py:117`, `scripts/fetch_eval_subsets.py:69`
- **Why it matters:** `live_r2.py:73` shifts `metrics_meso` by `-24h` to fabricate its own baseline, falsely flipping `normal_false_alarm_rate` from `2/7 = 28.6%` (FAIL) to `2/8 = 25.0%` (PASS). Meanwhile, `citation_groundedness=1.0` and `abstain_accuracy=0.75` are tautological when `retriever=None`, and `build_v2()` is stubbed. Decisions made on these numbers carry high risk of shipping a noisy or ungrounded system.
- **Exact remediation:**
  1. In `live_r2.py`, require real prior-24h Parquet partitions (`[t_start - 25h, t_start - 24h]`) and return `[]` if unavailable—never self-copy `metrics_rows`.
  2. Expand normal windows to `>= 50–100` truly independent healthy windows (across SMD machines, live Prometheus multi-day history, and clean RCAEval pre-fault slices) and report Wilson 95% CIs; add `re*tt` cases to `fetch_eval_subsets.py` and keep a strict **holdout split** untouched during constant tuning.
  3. Split `citation_groundedness` into `manifest_integrity_rate` vs actual RAG/LLM claim groundedness (run a separate Qdrant+LLM eval suite), and stop hardcoding `lag_s=0.0` in `arimms_dp/pipeline.py:73-75`.

#### 2. Online/Offline Telemetry Parity Breaks in Traces & Logs (+ Silent Fetch Failures)
- **Files:** `src/snapshot_builder/clients/base.py:73-83`, `src/snapshot_builder/clients/tempo.py:50-77`, `src/snapshot_builder/clients/loki.py:44-50, 71`, `src/arimms_dp/logs/snapshot_scorer.py:59, 109-115`, `src/snapshot_builder/builder.py:319, 343, 367, 389`
- **Why it matters:** Online Tempo omits `span_id`, `parent_span_id`, and `self_duration_ms` (causing inclusive-duration blame inversion), online Loki defaults unlabeled streams to `"INFO"` (100% silently dropped) and truncates forward at `limit=1000`, and `SnapshotBuilder._capture_*` swallows all exceptions with zero logging. Live Docker E2E never sent real telemetry through these clients.
- **Exact remediation:**
  1. Extend `TraceSpanRow` and `to_dict()` to carry `span_id`, `parent_span_id`, and `self_duration_ms`, and fetch span trees from Tempo (`/api/traces/{traceID}` for sampled traces or spanmetrics/OTel collector pre-aggregation), verifying parity against `rcaeval.py`.
  2. In `LokiReadOnlyClient`, either filter error lines in LogQL (`|~ "(?i)error|fatal|exception|timeout"`) or infer severity consistently in a **single shared helper** used by both online `LokiReadOnlyClient` and offline adapters; log errors with `logger.exception` in `SnapshotBuilder._capture_*`.
  3. Add a live Docker E2E test with real Prometheus/Loki/Tempo traffic producing non-empty `metrics_meso`, `logs_micro`, and `traces_micro` (`missing_sources=[]`), and tighten `ai_runtime/app.py:32-35` to fail closed unless explicitly opted out for local dev.

#### 3. Alert-Suppression Blind Spot, Future Lookahead & Fragile Heuristic Coupling in Scorers/RCA
- **Files:** `src/arimms_dp/metrics/snapshot_scorer.py:19-37, 118-124, 147`, `src/arimms_dp/logs/snapshot_scorer.py:109-115`, `src/arimms_dp/traces_events/snapshot_scorer.py:78-79, 97, 105`, `src/arimms_dp/pipeline.py:20-33`
- **Why it matters:** Using `np.max`/`np.min` in the metric tail floor lets a single outlier in yesterday's baseline mute real faults for 24 hours; `other_span_ms` and `split_ts = 0.45` leak future timestamps inside the window; `pipeline.py` regex-parses free-text `deviation` strings to weight PageRank; and `SNAPSHOT_FEATURE_SPEC` omits most active tuning constants.
- **Exact remediation:**
  1. Replace `np.max`/`np.min` in `metrics/snapshot_scorer.py:120-121` with robust upper/lower quantiles only (e.g., `p99`/`p01` with quantile-consistent divisor `2.326`, capped relative to `scale`)—or winsorize the T-24h baseline first.
  2. Replace `other_span_ms` (`logs/snapshot_scorer.py:109-115`) and `split_ts = 0.45` (`traces_events/snapshot_scorer.py:79`) with a dedicated pre-fault baseline window passed explicitly from `SnapshotHorizonsV1` (matching `metrics_macro_baseline` semantics) so scoring never looks past the candidate timestamp.
  3. Add a structured numeric `causal_z: float | None` field (instead of regex `_Z_RE`) on `AnomalyFindingV1` (or an internal scoring struct), move all scorer/PageRank/onset constants into `SNAPSHOT_FEATURE_SPEC` so `feature_set_hash` truly versions behavior, and close the `pyproject.toml` `import-linter` loophole by forbidding `storage.duckdb_client` and `storage` (except approved interfaces) in `ai_runtime` and `snapshot_builder`.

---

## P0 Remediation Status (2026-12-21)

The verbatim Principal SRE / ML Systems Reviewer audit above is preserved unchanged. All 3 P0 engineering items have been remediated locally (no `git push`), verified with `uv run lint-imports` (`7/7` kept) and `uv run pytest -v` (`78/78` passed), and re-benchmarked honestly (`eval-real-datasets-benchmark.md`, MLflow `7a6449004a45464192cbbe47a437968c`, feature hash `d70e78807bb1ddcd`).

| P0 Risk | Commit | Key Changes | Verification | Residual / Follow-up |
| --- | --- | --- | --- | --- |
| **P0-1: Tautological Benchmark Gates** | `32d22d6` | Removed `-24h` self-copy in `src/eval/datasets/adapters/live_r2.py` (requires `>= 18h` separated prior-day rows, else returns `[]`). Split `manifest_integrity_rate` from `citation_groundedness` in `src/eval/harness/snapshot_eval.py`; emits `citation_groundedness=None` when `retriever=None, llm=None`. Filtered `None` in `src/eval/mlflow_tracker.py` & `src/eval/cli.py`. | `test_live_r2_returns_empty_without_real_prior_day_baseline`, `test_snapshot_eval_without_rag_or_llm_reports_citation_groundedness_none`; 499-case benchmark honestly reports `normal_false_alarm_rate=0.2857 (2/7)` FAIL and `citation_groundedness=N/A`. | Expand independent normal windows to `>= 50–100`, add Train Ticket (`re*tt`) & holdout split, run separate Qdrant+LLM groundedness suite, and test `build_v2()`. |
| **P0-2: Online/Offline Parity, Logging & Fail-Closed Auth** | `9e40cb4` | Extended `TraceSpanRow` (`span_id`, `parent_span_id`, `self_duration_ms`). Updated `TempoReadOnlyClient` to fetch `/api/traces/{id}` OTLP span trees (capped at `25` traces) with fallback to `/api/search`. Switched `LokiReadOnlyClient` to `direction="backward"` (sorted asc) + `infer_log_severity()`. Added warning logs in `SnapshotBuilder._capture_*`. Made `_verify_dispatch_token` fail closed (`HTTP 503` unless `SRE_AGENT_ALLOW_UNAUTHENTICATED_DEV=true`). | `test_tempo_otlp_span_tree_loki_backward_severity_and_builder_logs`, `test_dispatch_token_fails_closed_unless_explicit_dev_opt_in`, `test_ai_runtime_healthz_and_contract_smoke`. | Add live Docker E2E feeding real Prometheus/Loki/Tempo traffic (`missing_sources=[]`); implement concrete `EventsQueryClient`. |
| **P0-3: Alert-Suppression Blind Spot, Lookahead, `causal_z` & `import-linter`** | `fb5e1e5` | Removed `np.max`/`np.min` from `metrics/snapshot_scorer.py` (pure `p99`/`p01` over `2.326` + winsorized `sigma_std` on `[p01, p99]`). Removed future `other_span_ms` in `logs/snapshot_scorer.py` and `split_ts=0.45` in `traces_events/snapshot_scorer.py`; anchored both to `t_true_start_ms` (with no-lookahead fallback for early-onset logs). Added `AnomalyFindingV1.causal_z`, removed `_Z_RE` regex from `pipeline.py`, bumped `SNAPSHOT_FEATURE_SPEC` to `v1.6` with full active hyperparameters. Tightened `pyproject.toml` `import-linter` to `7` contracts (forbids `storage`/`duckdb` in `ai_runtime`, no-DuckDB/offline-parquet on hot path, strict layering). | `test_single_baseline_spike_does_not_mute_metric_alert_for_24h`, `test_log_scorer_never_uses_future_logs_to_suppress_minute_zero_burst`, `test_trace_scorer_without_t_true_start_uses_static_fallback_only`, `test_pipeline_causal_strength_reads_numeric_causal_z_without_regex`; `uv run lint-imports` **7 kept, 0 broken**. Real RCA improved: `rca_top1 0.4167 → 0.4573`, `rca_top3 0.8069 → 0.8232`, `rca_mrr 0.5881 → 0.6169`. | Compute true staleness lag instead of `lag_s=0.0` in `pipeline.py`; tune PageRank only against a held-out split to close `rca_top1 < 0.60`. |

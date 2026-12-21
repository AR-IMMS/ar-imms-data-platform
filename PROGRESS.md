# AR-IMMS Master Goal Execution Progress

> Tracks sequential, stage-gated execution across Phases 1–5. Updated after every phase gate passes.

## Phase Checklist

- [x] **Phase 1 — Foundation, Versioned Contracts & Hot-Path Polish**
  - [x] `ar-imms-data-platform`: `src/contracts/{common,v1,compat}/` + `tests/test_contracts_v1.py` (`89e74f0`)
  - [x] `ar-imms-data-platform`: English `MASTER-GOAL.md`, `PROGRESS.md`, Makefile contract targets (`a214a52`)
  - [x] `ar-imms-infra`: Grafana `KeepLast` + `node_id` heartbeat rule (`noDataState: Alerting`) + Tempo `node_id`/`agent_id` dimensions (`09088a7`)
  - [x] `core-backend`: merge `feat/alert-incident-hotpath-hardening` -> `dev` (`9741933`), add `node_id` hint, 4-edge AI subgraph filter (no PDU/`powered_by`), 120s Restate timeout (`94e382c`)
  - [x] `shared-docs`: sync `origin/main` (`f0b695f`), export v1 JSON schemas, align ADR-0002 & monitoring OpenAPI (`9bff370`)
  - [x] Verification gates green across all repos
- [x] **Phase 2 — Snapshot Builder & Shared `arimms_dp` Engine**
  - [x] `ar-imms-data-platform`: `src/snapshot_builder/` (horizons, PyArrow Parquet/JSONL schemas, read-only Prom/Loki/Tempo HTTP clients, immutable `build_v1`/`build_v2`, SHA-256 verified `SnapshotReader`) + `pyproject.toml` `import-linter` boundaries (`ecde239`)
  - [x] `ar-imms-data-platform`: `src/arimms_dp/` 6-block pipeline over `IncidentSnapshotV1` (T-24h macro baseline Z-score, Drain3 60s/5m + 1s `onset_at`, time-window maintenance filter, 4-edge PageRank keeping non-telemetry `Rack`/`Cooling`/`Room`) + `make test-p2` (`e9c42c5`)
  - [x] Verification gates green (`lint-imports` 4/4, `pytest` 41/41, offline L1–L4 E2E passed)
- [x] **Phase 3 — Qdrant Knowledge Path & `ai-runtime` Agent Orchestration**
  - [x] `ar-imms-infra`: add Qdrant (`qdrant/qdrant:v1.13.6`) to `deploy/compose.local.yaml` (`62c8546`)
  - [x] `ar-imms-data-platform`: Qdrant compose service + 8 industry-standard runbooks (`93a4fab`)
  - [x] `ar-imms-data-platform`: `src/knowledge/` hybrid BM25+Dense embedder, chunker, indexer, pre-filtered retriever & abstain guard (`e8a4a79`)
  - [x] `ar-imms-data-platform`: DIP `SnapshotProviderPort`, `snapshot_builder.server`, LangGraph <= 2-round orchestrator, Gemini 2.5 Flash provider, strict `evidence_refs` guardrail & deterministic `degraded` fallback (`52a3940`)
  - [x] Live Docker Qdrant + Gemini 2.5 Flash E2E report (`docs/reports/e2e-phase3-qdrant-gemini.md`)
- [x] **Phase 4 — End-User APIs (`core-backend` Maintenance + Incident Polish + Ticket Wiring)**
  - [x] `core-backend` (`dev`): Incident API polish — proactive resolve from `OPEN|INVESTIGATING|REMEDIATING|VERIFYING`, `POST :incident_id/investigate` (`202`), `POST :incident_id/feedback` (`201`, emits `incidents.feedback.submitted` v1 aligned with `OperatorFeedbackV1`), `INCIDENT_TICKET_LINKS_PORT`, exposed detail fields, field-level Zod errors (`f07f169`)
  - [x] `core-backend` (`dev`): New `src/modules/maintenance/` module split into 4 dependency-ordered commits — v1 contracts & state machine (`e79b2e2`), use cases & opt-in asset lock semantics (`258e46a`), Mongo store/adapter/migration (`d9fc653`), REST controller/schemas/module (`3a4f50d`)
  - [x] `core-backend` (`dev`): Wire `MaintenanceModule`, `MAINTENANCE_MONGO_MIGRATIONS`, `TICKET_WORKFLOW_LINKS_PORT`, and `api/v1/maintenance.yaml` (`9bc06bc`)
  - [x] `shared-docs`: Add `maintenance-v1.openapi.yaml` and align `monitoring-incident-v1.openapi.yaml` (`580c642`)
  - [x] Verification gates green (`yaml.safe_load`, `tsc`, `eslint`, architecture 0 new violations, `prettier`, Jest 189/189 suites / 1,085 tests, `nest build`)
- [x] **Phase 5 — Knowledge Flywheel, Real-Dataset Eval, Release Gate & End-User Review**
  - [x] `ar-imms-data-platform`: `src/knowledge/feedback_consumer.py` + `tests/test_feedback_flywheel.py` (`8855270`) — verified-only Qdrant guard, drift counters, DIP golden archive callback, optional NATS helper
  - [x] `ar-imms-data-platform`: `notebooks/01_thermal_burst_feature_exploration.ipynb`, promoted `causal_ewma_slope` into `src/arimms_dp/` with `feature_set_hash` propagated to `EvidenceBundleV1.ext` & `IncidentBriefV1.ext` (`dc8d673`)
  - [x] `ar-imms-data-platform`: 4-edge `configs/topology_enrichment.yaml` + subset adapters (`rcaeval`, `smd`, `loghub`, `live_r2`) (`010fea5`, moved from `definitions/` to `configs/`)
  - [x] `ar-imms-data-platform`: Curbed single-child hub bias in `TopologyPageRankRanker` (`86d652c`)
  - [x] `ar-imms-data-platform`: Unified snapshot eval harness, offline SQLite MLflow 3.x tracking, immutable `ReleaseManifestV1` promote/rollback CLI & `Makefile` (`test-p5`, `eval-snapshots`) (`410d5e5`)
  - [x] `ar-imms-data-platform`: Live Docker Qdrant + Gemini 2.5 Flash E2E report (`docs/reports/e2e-phase5-full-platform.md`, `c4d1603`)
  - [x] `ar-imms-data-platform`: Concise English end-user guide (`docs/END-USER-GUIDE.md`) + Customer End-User Reviewer subagent report & resolution matrix (`docs/reports/customer-review-end-user-docs.md`, `2639fdf`)
  - [x] `shared-docs`: Aligned `monitoring-incident-v1.openapi.yaml` `ticket-draft` (`REMEDIATING`) and `/severity`, `/investigations` error responses (`70adf52`)

- [x] **Gap Remediation — Live Runtime Wiring, Product Backlog, Real Subsets & Live Docker E2E**
  - [x] `ar-imms-data-platform`: async `202` callback compatibility (`submitInvestigationSchema`), fail-closed `SRE_AGENT_DISPATCH_TOKEN`, `R2Store`/MinIO snapshot provider, and `nats-py` background `FeedbackFlywheelConsumer` (`faf946c`)
  - [x] `ar-imms-data-platform`: real subset dataset fetcher (`SMD` 7d × 2, `LogHub` `HDFS_2k`/`BGL_2k`, live Prometheus Parquet 122 rows; RCAEval GitHub archive `404`), honest benchmark report (`gate_passed=false`), `.gitignore` (`mlruns/`, `*.db`), Qdrant `v1.16.3` in `compose.yaml` (`5ac27c7`)
  - [x] `ar-imms-data-platform`: updated `docs/END-USER-GUIDE.md` (`cf65cd9`) and live Docker full-stack E2E report (`docs/reports/e2e-live-docker-fullstack.md`)
  - [x] `ar-imms-data-platform`: iterative real-dataset hardening `v1.2` → `v1.5` (`c4f618a`, `75ac55f`, `46e5e7c`, `26d4fea`, `82d75a5`, `b776c57`, `cb6c158`, `c12ed45`, `4dbb986`, `f9c4e2e`, `5344e63`, `9263ead`, `3295926`, `ecd2e63`) — 490 OB+SS RCAEval cases (`221.97 MB`) + 9 `traces.parquet` (`80.49 MB`), reaching `6/7` gates PASS on 500 real cases (`event_f1=0.9980`, `rca_top3=0.8069`, `rca_top1=0.4167`, `normal_false_alarm_rate=0.2500`, `abstain_accuracy=0.7500`)
  - [x] `ar-imms-data-platform`: independent Principal SRE / ML Systems Reviewer audit saved verbatim (`docs/reports/independent-architecture-eval-review.md` — Verdict: Demo `Conditional Go`, Production `No-Go`; flags `live_r2.py` self-baseline, online Tempo/Loki parity gaps, and `np.max`/`np.min` + lookahead heuristics)
  - [x] `ar-imms-data-platform`: P0 remediation (`fb5e1e5`, `9e40cb4`, `32d22d6`) — removed `np.max`/`np.min` & raw `np.std` single-spike blind spot, removed log/trace lookahead, added structured `causal_z`, tightened `import-linter` (`7/7`), added Tempo OTLP span-tree `self_duration_ms`, Loki `direction="backward"` + severity inference, `SnapshotBuilder` warning logs, fail-closed auth (`503`), removed `live_r2.py` self-baseline, and separated `manifest_integrity_rate` from `citation_groundedness` (`N/A` offline). Honest post-P0 benchmark (`499` real cases, `v1.6` / `d70e78807bb1ddcd`, MLflow `7a6449004a45464192cbbe47a437968c`): `event_f1=0.9980`, `rca_top3=0.8232`, `rca_top1=0.4573`, `rca_mrr=0.6169`, `normal_false_alarm_rate=0.2857 (2/7)`, `manifest_integrity_rate=1.0`, `citation_groundedness=N/A`
  - [x] `core-backend` (`dev`): `FeedbackOutboxNatsConsumer` (`b49d627`), manual asset `maintenance-state` endpoint (`433f49a`), maintenance compensating rollback & `Idempotency-Key` TTL migration (`9fc92f9`), RFC Problem Details Zod alignment & OpenAPI (`5448f86`)
  - [x] `shared-docs`: maintenance `Idempotency-Key` & service token OpenAPI alignment (`6591954`)
  - [x] `ar-imms-infra`: Qdrant `v1.16.3` + MinIO `ar-imms-snapshots` + `sre-agent` NATS/MinIO wiring + `deployment.py` (`bb4cbc0`), replaced removed Docker Hub `minio/minio` defaults with `pgsty/minio:latest` / `pgsty/mc:latest` (`826fda2`)

## Verification Log

| Phase | Repo | Command | Result |
| --- | --- | --- | --- |
| 1 | `ar-imms-data-platform` | `uv run lint-imports` | **PASS** (4 kept, 0 broken) |
| 1 | `ar-imms-data-platform` | `uv run pytest -v` | **PASS** (35 passed in 23.86s) |
| 1 | `ar-imms-data-platform` | `cd ingestion && CGO_ENABLED=0 go test ./...` | **PASS** (all packages ok) |
| 1 | `core-backend` | `pnpm typecheck && pnpm lint && pnpm format:check` | **PASS** (`tsc`, `eslint`, architecture 0 new violations, `prettier`) |
| 1 | `core-backend` | `pnpm exec jest --runInBand --testPathIgnorePatterns='\.worktrees' && pnpm build` | **PASS** (173 suites / 1,033 tests passed; `nest build` ok). Note: 12 unrelated failures existed only inside pre-existing `.worktrees/fleet-bootstrap-installer/`. |
| 1 | `ar-imms-infra` | `yaml.safe_load` + `git status --short` | **PASS** (pre-existing local/staged edits untouched) |
| 1 | `shared-docs` | `export_v1_json_schemas` + `git status --short` | **PASS** (4 schemas exported; pre-existing dirty files preserved) |
| 2 | `ar-imms-data-platform` | `uv run lint-imports && uv run pytest -v` | **PASS** (4 kept, 0 broken; 41 passed in 33.54s) |
| 2 | `ar-imms-data-platform` | `arimms-dp synth -> run-local -> dataset -> evaluate` | **PASS** (`quality_passed=True`, `ds-synth-01`, `eval-synth-01`) |
| 3 | `ar-imms-data-platform` | `uv run lint-imports && uv run pytest -v` | **PASS** (4 kept, 0 broken; 47 passed offline) |
| 3 | Live Qdrant + Gemini 2.5 Flash | `e2e_phase3.py` (Scenarios A/B/C) | **PASS** (A=`ok` 2.69s, B=`degraded`, C=`abstain`, snapshot created) |
| 4 | `core-backend` | `pnpm typecheck && pnpm lint && prettier --check && jest && pnpm build` | **PASS** (architecture 0 new violations; 189 suites / 1,085 tests passed; `nest build` ok) |
| 4 | `shared-docs` & `core-backend` | `yaml.safe_load` (OpenAPI v1 specs) | **PASS** (`OpenAPI YAML OK`) |
| 5 | Live Qdrant + Gemini 2.5 Flash + MLflow | `e2e_phase5.py` | **PASS** (`gate_passed=true`, `event_f1=1.0`, `rca_top1=1.0`, `normal_false_alarm_rate=0.0`, promote/rollback + flywheel ok) |
| 5 | `ar-imms-data-platform` | `uv run lint-imports && uv run pytest -v && go test ./... && eval-snapshots` | **PASS** (4 kept, 0 broken; 58 passed in 36.59s; Go ok; `eval-snapshots gate_passed=True`) |
| Gap | `core-backend` | `OpenAPI YAML`, `tsc --noEmit`, `eslint`, `check-architecture`, `jest`, `nest build` | **PASS** (0 new arch violations; 190/190 suites, 1,090/1,090 tests; `nest build` ok) |
| Gap | `ar-imms-data-platform` | `arimms-dp eval-snapshots` (real SMD + LogHub + live Prometheus) | **HONEST FAIL (`gate_passed=false`, `EXIT=1`)** — `event_f1=0.6667`, `normal_false_alarm_rate=0.6667`, `rca_top1=0.75`, `citation_groundedness=1.0`, `abstain_accuracy=0.3333` (see `docs/reports/eval-real-datasets-benchmark.md`) |
| Gap | Live Docker stack (`ar-imms`) | Service-to-service E2E (`Grafana -> core -> sre-agent 202 -> MinIO v1/v2 -> callback 409 -> NATS -> Qdrant incident_cases`) | **PASS** (6/6 health HTTP 200, migration `20261221T060000Z` applied, Restate registered, verified indexed & unverified rejected; JWT human login skipped due to rotated `it-admin` password; Qdrant `1.20.1` vs `1.16.3` warning logged) |
| Audit | `ar-imms-data-platform` | `eval-snapshots` `v1.5` (`500` real cases + `9` traces, MLflow `dca978c380ef4b58be9d7dcb16135865`) + `lint-imports` + `pytest` | **`6/7` GATES PASS (`gate_passed=false`, `rca_top1=0.4167 < 0.60`)**; `lint-imports` 4/4 kept; `pytest` 70 passed |
| Audit | Independent subagent | Principal SRE / ML Systems Reviewer (`docs/reports/independent-architecture-eval-review.md`) | **Demo: Conditional Go · Production: No-Go** (3 concrete risks documented for next remediation cycle) |
| P0 Fix | `ar-imms-data-platform` | `lint-imports` (`7/7`) + `pytest -v` (`78/78`) + `eval-snapshots` `v1.6` (`499` real cases, MLflow `7a6449004a45464192cbbe47a437968c`) | **HONEST FAIL (`gate_passed=false`, `EXIT=1`)** — `event_f1=0.9980`, `rca_top3=0.8232` (+1.63 pts), `rca_top1=0.4573` (+4.06 pts, `< 0.60`), `rca_mrr=0.6169`, `normal_false_alarm_rate=0.2857 (2/7 > 0.25)`, `abstain_accuracy=0.7143`, `manifest_integrity_rate=1.0`, `citation_groundedness=N/A`, `degraded_fallback_rate=1.0` |

## Commit Ledger (No Push)

- `ar-imms-data-platform` (`main`): `89e74f0`, `a214a52`, `97c7547`, `ecde239`, `e9c42c5`, `db368c2`, `93a4fab`, `e8a4a79`, `52a3940`, `0268263`, `5183055`, `8855270`, `dc8d673`, `010fea5`, `86d652c`, `410d5e5`, `c4d1603`, `2639fdf`, `faf946c`, `5ac27c7`, `cf65cd9`, `e095110`, `7f71307`, `c4f618a`, `75ac55f`, `46e5e7c`, `26d4fea`, `82d75a5`, `b776c57`, `cb6c158`, `c12ed45`, `4dbb986`, `f9c4e2e`, `5344e63`, `9263ead`, `3295926`, `ecd2e63`, `d74811b`, `fb5e1e5`, `9e40cb4`, `32d22d6` (+ post-P0 docs commit)
- `ar-imms-infra` (`main`): `09088a7`, `62c8546`, `bb4cbc0`, `826fda2`
- `core-backend` (`dev`): `94e382c` (on top of ff-merged `9741933`), `f07f169`, `e79b2e2`, `258e46a`, `d9fc653`, `3a4f50d`, `9bc06bc`, `b49d627`, `433f49a`, `9fc92f9`, `5448f86` (backup tag: `backup/pre-split-maintenance`)
- `shared-docs` (`main`): `9bff370`, `580c642`, `70adf52`, `6591954`

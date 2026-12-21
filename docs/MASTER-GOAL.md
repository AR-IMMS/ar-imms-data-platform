# AR-IMMS Data Platform, AI Runtime & End-User APIs — Master Goal

> **Status:** Active Execution Baseline (updated 2026-12-20)  
> **Scope:** `ar-imms-data-platform` (primary), `core-backend` (edge polish + Maintenance + Feedback), `ar-imms-infra` (config-only), `shared-docs` (dual source of truth)  
> **Non-Goal:** Do not modify `ar-imms-frontend`.

---

## 1. Engineering & Anti-Technical-Debt Principles

1. **One Logical Change, Small Ordered Commits:** Keep commits focused (~400-600 LOC max, excluding lockfiles/generated code), ordered `contracts -> domain -> application -> infra -> presentation -> wiring -> e2e -> docs`. Unit tests ship with the code they test. Conventional Commits (<= 100 chars). Never `--no-verify`. Never push unless asked.
2. **Dual Source of Truth:** Keep code and docs (`docs/`, `api/`, `shared-docs/`) synchronized. Keep docs concise and in English, reflecting implemented code truthfully.
3. **Tool-Enforced Architectural Boundaries:** Keep all `import-linter` contracts green (`contracts` isolated; `storage` isolated; anti-leakage banning `eval`/`storage.gt_reader` from `arimms_dp`/`ai_runtime`/`knowledge`; `ai_runtime` read-only storage boundary). Cross-module calls in `core-backend` must use public `contracts/` or events.
4. **Strict Scope Discipline:** No speculative refactoring, no unnecessary abstractions, and **no `PDU` nodes or `powered_by` edges** inside Data Platform, RCA, or dataset enrichment.
5. **Maintainability, Extensibility & Industry-Standard Docs:** Target <= 300-400 LOC per source file. Extend via `Protocol`/`Port`/`Registry`. Use Google-style Python docstrings (with units `_ms`, `_s`, `_bytes`) and TSDoc for TypeScript. Inline comments explain *why* (invariants, edge cases, failure modes), not obvious syntax.
6. **Zero Secrets & Git Safety:** Never commit `.env`, keys, tokens, or local data. Always stage explicit paths (never `git add .`) to preserve unrelated local edits.
7. **Strict Hot Path vs Cold Path Separation:** Online investigation reads short windows directly from LGTM and freezes `IncidentSnapshotV1` (manifest JSON + Parquet/JSONL URIs). **No DuckDB on the online hot path** and no LGTM+Parquet boundary stitching. Cold path (`NATS -> telemetry-sink -> Parquet -> DuckDB`) serves training, Golden Datasets, and offline eval.
8. **Single Engine Across Online & Offline:** Both Online (`ai-runtime`) and Offline (`Eval Harness`) run the exact same `arimms_dp` engine on immutable `IncidentSnapshotV1` artifacts to eliminate train/serve skew.
9. **Fail-Safe & Human-in-the-Loop:** AI is strictly read-only advisory. LLM errors must fall back to deterministic `IncidentBriefV1` (`status: degraded`). Maintenance completion never auto-resolves Incidents or auto-closes Tickets; `ABORTED`/`CANCELLED` never auto-unlocks Assets.
10. **Verified Completion:** Run all applicable verification gates before committing each phase and record E2E verification reports. Offline CI tests (`pytest`) must never depend on live LLM API keys.

---

## 2. Locked Architectural & Business Decisions

1. **Alert -> Incident Hot Path (`core-backend`):** Deterministic filtering/grouping via `IncomingAlertBatch` (`Adjudicator` stays `noop`). Grafana removes `noDataState: OK` and adds `node_id` heartbeat rule with `noDataState: Alerting`.
2. **`IncidentSnapshotV1` Black-Box Contract:** Immutable `manifest.json` + SHA-256 checksum on R2 (`snapshots/v1/`). Heavy telemetry (metrics/logs/traces/events) lives in Parquet/JSONL **file URIs**, never embedded in JSON.
3. **Fixed Multi-Horizon Lookback:** `t_true_start = min(alert.startsAt) - 120s`. Three fixed windows:
   - **Micro (±5m around `t_true_start`):** Raw error logs & traces.
   - **Meso (60m before `t_true_start`):** 15s metrics & change events.
   - **Macro (`T - 24h`):** Matching-hour baseline slice so Z-score is uncontaminated by the incident.
4. **2-Round Safety Net & `IncidentBriefV1`:** Guardrail may emit `EvidenceRequestV1` (hard-capped at `round == 2`, fixed `6h` or `24h` expansion) -> `Snapshot v2`. Brief `status` is strictly `ok | degraded | abstain` with `evidence_refs` pointing into `snapshot_id`.
5. **Topology Scope (No PDU / No `powered_by`):** Hierarchy is `Site -> Room -> Rack -> Asset/Server/Cooling -> Workload`. Active RCA edges are `contains`, `runs_on`, `depends_on`, `cooled_by`.
6. **Incident Lifecycle & Operator Autonomy:** Keep `incident.ts` states (`CANDIDATE`, `DISMISSED`, `OPEN`, `INVESTIGATING`, `REMEDIATING`, `VERIFYING`, `RESOLVED`, `CLOSED`) without adding new states. Allow **proactive Operator `Resolve`** (do not deadlock waiting for Grafana `resolved` webhook) and **manual retry AI investigation** when a run fails/times out. `INVESTIGATING` denotes the async Restate workflow execution (`InvestigationRun`).
7. **Maintenance Activity State Machine (Flow 05):** `[*] -> PLANNED` (from Ticket) -> `IN_PROGRESS` -> `COMPLETED` (`Outcome qualified`) or `ABORTED` (`Abort [authorized]`); `PLANNED -> CANCELLED` (`Cancel [authorized]`). Opt-in `ACTIVE -> MAINTENANCE` asset lock (`requires_asset_lock=true`); `COMPLETED` releases lock only when no other locking activity is `IN_PROGRESS`; `ABORTED`/`CANCELLED` never auto-unlock.
8. **Optional Feedback & Poisoning Guard:** Separate optional `POST /api/v1/incidents/:id/feedback` endpoint. Only `IncidentCaseV1` with `verified_by_engineer = true` enters Qdrant `incident_cases` and R2 `golden/v1/`.

---

## 3. Contract Versioning Rules

1. Organize by major version package (`src/contracts/v1/`, only create `v2/` on breaking changes).
2. All internal contracts inherit `VersionedModel` (`schema` / `schema_version` + `ext`).
3. Centralize version parsing and future upcasters in `src/contracts/compat/registry.py`.
4. Align versions across Code (`contracts/v1/`), R2 (`telemetry/v1/`, `snapshots/v1/`, `golden/v1/`, `releases/v1/`), HTTP (`/api/v1/`, `/v1/investigations`), and NATS (`*.v1`).

---

## 4. Five-Phase Master Roadmap

- **Phase 1 — Foundation, Versioned Contracts & Hot-Path Polish:** `src/contracts/{common,v1,compat}/`, English `MASTER-GOAL.md` & `PROGRESS.md`, Grafana heartbeat rule + Tempo `node_id` dimensions, `core-backend` hardening merge + `node_id` hint + 4-edge AI subgraph + 120s Restate timeout, `shared-docs` v1 JSON schemas & ADR-0002 alignment.
- **Phase 2 — Snapshot Builder & Shared `arimms_dp` Engine:** Independent `src/snapshot_builder/` package (Prom/Loki/Tempo read-only clients, Fixed 3-Horizon + Round 2 `6h`/`24h`, Parquet/JSONL URIs + `manifest.json` on `Store`), `arimms_dp.pipeline` facade running 6 blocks on `IncidentSnapshotV1` (Z-score vs `T-24h`, Drain3 `60s/5m`, maintenance `[start_at, end_at]` filter, 4-edge PageRank keeping non-telemetry `Rack`/`Cooling`/`Room`).
- **Phase 3 — Qdrant Knowledge Path & `ai-runtime` Agent Orchestration:** Qdrant in Docker Compose, real industry runbooks (`definitions/runbooks/*.md`), Hybrid BM25 + Dense `KnowledgeIndexer`/`KnowledgeRetriever` with hard metadata pre-filter & abstain, `ai-runtime` LangGraph orchestrator (<= 2 rounds, 90s deadline, `EvidenceRequestV1 -> Snapshot v2`, Gemini 2.5 Flash LLM with strict `evidence_refs` check & deterministic `degraded` fallback).
- **Phase 4 — End-User APIs (`core-backend` + OpenAPI):** Incident proactive `Resolve`, manual retry `investigate`, optional `feedback` -> NATS outbox `incidents.feedback.submitted.v1`, `IncidentBriefV1` idempotent callback, detailed Zod `400` errors; new `src/modules/maintenance/` vertical slice (`PLANNED/IN_PROGRESS/COMPLETED/ABORTED/CANCELLED` + opt-in asset lock); `TicketWorkflowLinksPort` wiring; OpenAPI `maintenance.yaml` & updated `monitoring-incident-v1.openapi.yaml`.
- **Phase 5 — Knowledge Flywheel, Real-Dataset Offline Eval & Release Gate:** NATS feedback consumer (`verified_by_engineer=true` -> Qdrant + R2 `golden/v1/`), subset real-dataset adapters (`RCAEval`, `SMD`, `LogHub`, live R2 Parquet), unified Eval Harness (AD/RCA + RAG groundedness/abstain gates), MLflow offline + `ReleaseManifestV1` promotion/rollback, E2E verification reports, concise end-user guide + customer-perspective subagent review report.

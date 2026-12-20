# AR-IMMS End-User Guide: Alerts, AI Triage & Maintenance

> Concise operational guide reflecting the implemented code in `core-backend`, OpenAPI contracts in `shared-docs`, and the Data Platform in `ar-imms-data-platform`.
> **Local base URL:** `http://localhost:3000` (API-first backend; authenticate via IAM bearer token as `$TOKEN`).

## 1. End-to-End Business Flow

1. **Detect (Hot Path):** Grafana Unified Alerting posts firing/resolved alerts to `POST /api/v1/monitoring/alerts/grafana` (static bearer token `MONITORING_GRAFANA_WEBHOOK_TOKEN`). Alerts are normalized, deduplicated, linked to `asset_ref` (or marked `UNRESOLVED`), and grouped into an Incident `CANDIDATE`. No ML/LLM runs on this path.
2. **Triage (Human-in-the-Loop):** Review live updates via `GET /api/v1/incidents/stream` (SSE) or `GET /api/v1/incidents`. Confirm a `CANDIDATE` to `OPEN` or dismiss it to `DISMISSED`.
3. **Investigate (Read-Only AI Brief):** Confirming an Incident queues an asynchronous investigation workflow when `INCIDENT_AUTO_INVESTIGATION_ENABLED=true`; you can also retry manually with `POST /api/v1/incidents/{incident_id}/investigate` (no request body, allowed only in `OPEN` or `INVESTIGATING`). Check progress/errors in `investigation_runs[]` (`REQUESTED | RUNNING | COMPLETED | FAILED | TIMED_OUT` + `failure_code`). The Data Platform freezes a 3-horizon `IncidentSnapshotV1`, runs `arimms_dp`, searches Qdrant, and returns an `IncidentBriefV1`:
   - `ok` — Grounded LLM summary, hypotheses, checklist, and verified `evidence_refs`.
   - `degraded` — Deterministic `arimms_dp` findings + RCA returned safely when the LLM fails or times out.
   - `abstain` — Returned when no telemetry anomaly and no runbook/case meet grounding thresholds.
4. **Remediate (Ticket & Maintenance Activity):**
   - Create a reviewed draft via `POST /api/v1/incidents/{incident_id}/ticket-draft` (allowed in `OPEN`, `INVESTIGATING`, or `REMEDIATING`).
   - Convert it to a Ticket via `POST /api/v1/tickets/from-reviewed-draft` (or create directly via `POST /api/v1/tickets`) to obtain the required integer `ticket_id`.
   - Create a `PLANNED` Maintenance Activity via `POST /api/v1/maintenance-activities` (note: no built-in calendar scheduling fields exist; track scheduled windows in the Ticket/external change calendar). Linking `incident_id` transitions an `OPEN` or `INVESTIGATING` Incident to `REMEDIATING` within the same transaction, which blocks further `/investigate` retries and late AI callbacks (`POST /investigations`).
   - Execute `start` -> `PATCH /steps/{step_id}` -> `complete` (or `abort` / `cancel`).
5. **Verify, Resolve, Close & Teach:** When all linked alerts report `resolved` while an Incident is `OPEN`, `INVESTIGATING`, or `REMEDIATING`, it **automatically** transitions to `VERIFYING` and sets `recovery_observed: true` (a new `firing` alert clears `recovery_observed` to `false` without reverting status). Resolve proactively from `OPEN`, `INVESTIGATING`, `REMEDIATING`, or `VERIFYING` with a required `resolution_summary`, optionally close with `closure_note`, and submit engineer feedback. Feedback enters Qdrant `incident_cases` **only** when all 3 gates hold: `verified_by_engineer: true`, `label != "false_positive"`, and non-empty `confirmed_root_cause`.

## 2. Safety Guarantees & Known Operational Limits

- **Opt-in Asset Locking:** Maintenance Activities lock referenced assets into `MAINTENANCE` on `start` only when `requires_asset_lock: true` (requires non-empty `asset_ids`, else HTTP `400`).
- **Safe Unlocking:** `complete` unlocks an asset back to `ACTIVE` only when no other locking `IN_PROGRESS` activity shares it. `abort` **never** auto-unlocks assets. `cancel` **never** touches asset lifecycle state.
- **Partial Lock & Manual Unlock Caveat:** `start` commits `IN_PROGRESS` before calling `AssetTopologyMaintenanceCommands` for each asset in a loop; if locking asset *N* fails, the activity stays `IN_PROGRESS` with earlier assets already locked. No public HTTP endpoint exists yet on `asset-topology` to manually transition an asset from `MAINTENANCE` back to `ACTIVE` — manual recovery currently requires an internal `AssetTopologyMaintenanceCommands` call / admin runbook.
- **No Silent Auto-Closure:** Completing or aborting a Maintenance Activity **never** auto-resolves an Incident or auto-closes a Ticket.
- **No Memory Poisoning:** Unverified feedback increments drift counters only and is rejected from Qdrant indexing.
- **Bounded AI Execution:** Expansion is hard-capped at **Round 2** (fixed `6h`/`24h` windows) with a 120s Restate workflow timeout.
- **Topology Scope:** Data Platform RCA uses 4 active edges (`contains`, `runs_on`, `depends_on`, `cooled_by`). `PDU` nodes and `powered_by` edges are excluded.

## 3. REST API Quick Reference

- **Auth:** Human endpoints require `Authorization: Bearer <HumanAccessToken>` plus the IAM permission listed below. Service endpoints (`POST /monitoring/alerts/grafana`, `POST /incidents/{id}/investigations`) verify static bearer tokens via `MONITORING_GRAFANA_WEBHOOK_TOKEN` and `MONITORING_SRE_AGENT_TOKEN`.
- **Pagination & Correlation:** List endpoints accept `cursor`, `page_size` (`1–100`, default `20`), and optional `X-Request-Id`.
- **Validation Errors:** `incidents` and `maintenance` return HTTP `400` with `{ message, errors: [{ path, code, message }] }`. (Alignment with RFC Problem Details `field[]` in `core-api-baseline.openapi.yaml` is tracked separately.)
- **Idempotency:** Supported via `Idempotency-Key` header (max 255 chars; payload mismatch returns `409`) on Grafana ingress and Incident mutations (`confirm`, `dismiss`, `investigate`, `ticket-draft`, `resolve`, `close`, `feedback`). **Maintenance endpoints do not support `Idempotency-Key`.**

### Monitoring & Incidents

| Method | Path | Status | Permission | Key Params / Body |
| --- | --- | --- | --- | --- |
| `POST` | `/api/v1/monitoring/alerts/grafana` | `202` / `400,401,409` | `MONITORING_GRAFANA_WEBHOOK_TOKEN` | Grafana webhook payload; supports `Idempotency-Key` |
| `GET` | `/api/v1/monitoring/alerts` | `200` | `monitoring:read` | `cursor`, `page_size`, `incident_id`, `status`, `link_status`, `signal_class`, `asset_ref` |
| `GET` | `/api/v1/incidents` | `200` | `incident:read` | `cursor`, `page_size`, `status`, `severity`, `site_id`, `asset_ref` |
| `GET` | `/api/v1/incidents/stream` | `200` | `incident:read` | SSE stream (7 incident events + 25s `heartbeat`; `Last-Event-ID` numeric replay capped at 200 events — refresh via REST on reconnect) |
| `GET` | `/api/v1/incidents/{incident_id}` | `200` / `404` | `incident:read` | Returns `alerts`, `blast_radius_asset_refs`, `investigations`, `investigation_runs`, `maintenance_activity_ids`, `recovery_observed`, `ticket_id`, `derived_severity`, `severity_overridden`, `dismiss_reason`, `resolution_summary`, `closure_note`, `last_alert_at` |
| `POST` | `/api/v1/incidents/{incident_id}/confirm` | `200` / `404,409` | `incident:manage` | Optional `{ reason }`; `CANDIDATE -> OPEN`; `Idempotency-Key` |
| `POST` | `/api/v1/incidents/{incident_id}/dismiss` | `200` / `404,409` | `incident:manage` | Required `{ reason }`; `CANDIDATE -> DISMISSED`; `Idempotency-Key` |
| `PATCH` | `/api/v1/incidents/{incident_id}/severity` | `200` / `404,409` | `incident:manage` | Required `{ severity, reason }`; `409` on `DISMISSED`/`CLOSED` |
| `POST` | `/api/v1/incidents/{incident_id}/investigate` | `202` / `404,409` | `incident:manage` | No body; manual AI retry (`OPEN\|INVESTIGATING`); `Idempotency-Key` |
| `POST` | `/api/v1/incidents/{incident_id}/investigations` | `201` / `400,401,404,409` | `MONITORING_SRE_AGENT_TOKEN` | Internal AI agent brief callback (`OPEN\|INVESTIGATING` only) |
| `POST` | `/api/v1/incidents/{incident_id}/ticket-draft` | `201` / `404,409` | `incident:manage` | Required `{ title, description }`, optional `asset_ids` (`OPEN\|INVESTIGATING\|REMEDIATING`); `Idempotency-Key` |
| `POST` | `/api/v1/incidents/{incident_id}/resolve` | `200` / `404,409` | `incident:manage` | Required `{ resolution_summary }`; `OPEN\|INVESTIGATING\|REMEDIATING\|VERIFYING -> RESOLVED`; `Idempotency-Key` |
| `POST` | `/api/v1/incidents/{incident_id}/close` | `200` / `404,409` | `incident:manage` | Optional `{ closure_note }`; `RESOLVED -> CLOSED`; `Idempotency-Key` |
| `POST` | `/api/v1/incidents/{incident_id}/feedback` | `201` / `400,404,409` | `incident:manage` | Required `{ label }`, optional `investigation_id`, `confirmed_root_cause`, `effective_steps`, `verified_by_engineer`, `notes`; emits `incidents.feedback.submitted` v1; `Idempotency-Key` |

SSE event types: `incident.candidate_created`, `incident.status_changed`, `incident.investigation_requested`, `incident.investigation_started`, `incident.investigation_ready`, `incident.investigation_failed`, `incident.recovery_observed`, plus `heartbeat`.

### Maintenance Activities

State machine: `PLANNED -> IN_PROGRESS | CANCELLED`, `IN_PROGRESS -> COMPLETED | ABORTED`. No update/PATCH endpoint exists for `PLANNED` activities (cancel and recreate to change fields).

| Method | Path | Status | Permission | Key Params / Body |
| --- | --- | --- | --- | --- |
| `GET` | `/api/v1/maintenance-activities` | `200` | `maintenance:read` | `cursor`, `page_size`, `ticket_id`, `incident_id`, `status`, `asset_id` |
| `GET` | `/api/v1/maintenance-activities/{activity_id}` | `200` / `404` | `maintenance:read` | Activity detail and checklist steps |
| `POST` | `/api/v1/maintenance-activities` | `201` / `400,404` | `maintenance:manage` | Required `{ ticket_id, title }`; optional `incident_id`, `description`, `asset_ids` (max 100), `requires_asset_lock` (default `false`), `assigned_to`, `steps` (max 100) |
| `POST` | `/api/v1/maintenance-activities/{activity_id}/start` | `200` / `404,409` | `maintenance:execute` | `PLANNED -> IN_PROGRESS`; locks assets if `requires_asset_lock: true` |
| `PATCH` | `/api/v1/maintenance-activities/{activity_id}/steps/{step_id}` | `200` / `404,409` | `maintenance:execute` | Required `{ status }`, optional `note` (`IN_PROGRESS` only) |
| `POST` | `/api/v1/maintenance-activities/{activity_id}/complete` | `200` / `404,409` | `maintenance:execute` | Required `{ outcome }`, optional `outcome_note` (`IN_PROGRESS -> COMPLETED`) |
| `POST` | `/api/v1/maintenance-activities/{activity_id}/abort` | `200` / `404,409` | `maintenance:manage` | Required `{ reason }` (`IN_PROGRESS -> ABORTED`; no auto-unlock) |
| `POST` | `/api/v1/maintenance-activities/{activity_id}/cancel` | `200` / `404,409` | `maintenance:manage` | Required `{ reason }` (`PLANNED -> CANCELLED`; no asset change) |

### Enums

- `IncidentStatus`: `CANDIDATE | DISMISSED | OPEN | INVESTIGATING | REMEDIATING | VERIFYING | RESOLVED | CLOSED`
- `IncidentSeverity`: `CRITICAL | HIGH | MEDIUM | LOW`
- `SignalClass`: `metric | log | trace | availability | anomaly`
- `LinkStatus`: `LINKED | UNRESOLVED` | Alert `status`: `firing | resolved`
- `InvestigationRun.status`: `REQUESTED | RUNNING | COMPLETED | FAILED | TIMED_OUT`
- `InvestigationReport.status`: `ok | degraded | abstain`
- `Feedback label`: `accurate | false_positive | wrong_rca | unhelpful_checklist`
- `MaintenanceStatus`: `PLANNED | IN_PROGRESS | COMPLETED | ABORTED | CANCELLED`
- `MaintenanceOutcome`: `RESOLVED_CONFIRMED | PARTIAL | UNRESOLVED | INSPECTION_ONLY | NO_ACTION`
- `MaintenanceStepStatus`: `PENDING | IN_PROGRESS | COMPLETED | SKIPPED | FAILED`

### Examples: Create Maintenance Activity & Submit Verified Feedback

```bash
curl -X POST "http://localhost:3000/api/v1/maintenance-activities" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "ticket_id": 42,
    "incident_id": "inc-101",
    "title": "Inspect CRAC-01 compressor",
    "asset_ids": ["asset-crac-01"],
    "requires_asset_lock": true,
    "steps": [{"title": "Switch rack loop to backup CRAC-02", "runbook_ref": "rb-rack-cooling-thermal"}]
  }'

curl -X POST "http://localhost:3000/api/v1/incidents/inc-101/feedback" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Idempotency-Key: fb-inc-101-1" \
  -H "Content-Type: application/json" \
  -d '{
    "investigation_id": "inv-101",
    "label": "accurate",
    "confirmed_root_cause": "CRAC-01 compressor tripped causing rack thermal rise",
    "effective_steps": ["Fail over loop to backup CRAC-02", "Reset CRAC-01 breaker"],
    "verified_by_engineer": true,
    "notes": "Confirmed on site"
  }'
```

## 4. Operator & Developer CLI (`ar-imms-data-platform`)

Run inside `ar-imms-data-platform/`. `make run-agent` only starts FastAPI on `:8090`; configure `PROMETHEUS_URL`, `LOKI_URL`, `TEMPO_URL`, `QDRANT_URL` (default `http://127.0.0.1:6333`), `CORE_CALLBACK_BASE_URL`, and `GEMINI_API_KEY` (or use `make up` for Compose).

| Command | Purpose |
| --- | --- |
| `make up-qdrant` / `make up` / `make down` | Start Qdrant only, start full Compose stack, or stop services |
| `make index-runbooks` | Index `definitions/runbooks/*.md` into Qdrant (override with `QDRANT_URL=...`) |
| `make run-agent` | Start FastAPI AI runtime (`snapshot_builder.server:app`) on `:8090` |
| `make compact-local` / `make compact-r2` | Compact closed `telemetry/v1` Parquet partitions (`COMPACT_ARGS=--dry-run`) |
| `make eval-snapshots` | Run unified snapshot eval across RCAEval/SMD/LogHub/live Parquet subsets |
| `make test-contracts` / `test-p2` / `test-p3` / `test-p5` | Run phase test suites with `lint-arch` (`import-linter`) checks |
| `make check` | Build/test Go sink, run pytest, `lint-arch`, and offline synthetic E2E |

Offline release management (`promote` refuses reports where `gate_passed` is `false`; `rollback` requires an already-published `--target-release-id`):

```bash
uv run arimms-dp eval-snapshots --data-root .local-data --definitions definitions --release-id rel-v1 --mlflow-uri sqlite:///.local-data/mlflow.db
uv run arimms-dp promote --data-root .local-data --release-id rel-v1 --alias production --report-path .local-data/eval-snapshots-report.json
uv run arimms-dp rollback --data-root .local-data --alias production --target-release-id rel-v0
```

## 5. Troubleshooting

- **AI Brief returns `degraded`:** Check `GEMINI_API_KEY` and egress to Gemini API. Deterministic `arimms_dp` findings and RCA remain intact.
- **AI Brief returns `abstain`:** Expected when no telemetry anomaly occurred and no runbook/case met retrieval relevance thresholds (`min_score=0.20`, `min_lexical_overlap=0.30`).
- **Asset stays `MAINTENANCE` after `complete` or `abort`:** Another locking `IN_PROGRESS` activity may still share it, or the activity was aborted (never auto-unlocked). See the manual recovery caveat in Section 2.
- **Feedback not appearing in RAG:** Verify all three gates: `verified_by_engineer: true`, `label != "false_positive"`, and non-empty `confirmed_root_cause`.

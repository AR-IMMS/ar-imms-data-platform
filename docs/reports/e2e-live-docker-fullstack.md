# Live Docker Full-Stack E2E Verification Report

**Date:** 2026-12-21  
**Stack:** `ar-imms` local Docker Compose (`compose.yaml` + `compose.local.yaml` + `compose.bootstrap.yaml`, no `--remove-orphans`)  
**MinIO Storage:** `pgsty/minio:latest` + `pgsty/mc:latest` (drop-in mirror replacing removed Docker Hub `minio/minio` defaults; private buckets `ar-imms-artifacts` and `ar-imms-snapshots`)  
**Qdrant:** `qdrant/qdrant:v1.16.3` (`runbooks` collection migrated and re-indexed to `32` chunks)

## 1. Service Health & Migration Verification

| Check | Result | Notes |
| --- | --- | --- |
| MongoDB migrations | **PASS** | `20261221T060000Z_maintenance_idempotency_ttl` applied (`Applied: 1; skipped: 20`) |
| Grafana (`:13000/api/health`) | **HTTP 200** | Running |
| OTel Gateway (`:14133/`) | **HTTP 200** | Running |
| Core Backend (`:18080/health/ready`) | **HTTP 200** | Running with NATS JetStream & Restate host |
| SRE Agent (`:18090/healthz`) | **HTTP 200** | Running with MinIO `R2Store` + `nats-py` flywheel worker |
| Qdrant (`:6333/collections/runbooks`) | **HTTP 200** | `points_count=32` |
| MinIO (`:9000/minio/health/live`) | **HTTP 200** | `ar-imms-artifacts` & `ar-imms-snapshots` created (private) |
| Restate `IncidentInvestigationIngress` | **HTTP 200** | `public: true`, `revision: 1` |
| Restate `IncidentInvestigationWorkflow` | **HTTP 200** | `public: false`, `revision: 1` |

## 2. Live Service-to-Service E2E Results

Sanctioned service tokens were read purely from local untracked `ar-imms-infra/deploy/{.env,env/sre-agent.env}` (never printed or committed).

### Step A — Grafana Webhook → `core-backend` (`:18080`)
- `POST /api/v1/monitoring/alerts/grafana` (valid bearer + `Idempotency-Key`): **HTTP `202`**, created `inc-b8883d57-278a-4f2c-8ec1-7b52d81e9d33` (`CANDIDATE`).
- Replay with identical `Idempotency-Key`: **HTTP `202`**, returned the exact same `incident_id`.
- Malformed payload (`{"alerts": "not-an-array"}`): **HTTP `400`** RFC Problem Details (`type`, `title`, `status`, `detail`, and `errors[]` array present).

### Step B — `sre-agent` (`:18090`) → MinIO (`ar-imms-snapshots`) → `core-backend` Callback
- Missing bearer token on `POST /v1/investigations`: **HTTP `401`** (fail-closed `SRE_AGENT_DISPATCH_TOKEN`).
- Valid bearer token + `core-backend` `InvestigationContextPayload` shape: **HTTP `202 Accepted`**.
- **MinIO snapshot artifacts created:**
  - `snapshots/v1/inc-b8883d57-278a-4f2c-8ec1-7b52d81e9d33/v1/manifest.json`
  - `snapshots/v1/inc-b8883d57-278a-4f2c-8ec1-7b52d81e9d33/v2/manifest.json`
  - Verified manifest fields: `schema="1.0"`, `snapshot_id="snap-inc-b8883d57-278a-4f2c-8ec1-7b52d81e9d33-v1"`, `sha256` present (prefix `f8673ec1c37c9b2c`), `missing_sources=["metrics_meso","metrics_macro_baseline","logs_micro","traces_micro"]`.
- **Cross-container callback verified:** `ar-imms-sre-agent-1` delivered `POST http://core-backend:8080/api/v1/incidents/inc-b8883d57-278a-4f2c-8ec1-7b52d81e9d33/investigations`, passed `SreAgentTokenGuard` and strict `submitInvestigationSchema` Zod validation, and reached the domain rule returning **HTTP `409`** (`Cannot submit investigation while Incident is in status CANDIDATE`), as expected without human `confirm`.
- Sync call (`POST /v1/investigations?sync=true`, no telemetry for synthetic `e2e-node-*`): **HTTP `200`**, `status="abstain"`, `snapshot_id="snap-inc-b8883d57-278a-4f2c-8ec1-7b52d81e9d33-sync-v2"`, `evidence_refs_count=1` (honest abstention).

### Step C — NATS JetStream (`INCIDENT_EVENTS`) → `sre-agent` Flywheel → Qdrant `incident_cases`
- Confirmed JetStream stream `INCIDENT_EVENTS` exists (initialized by `core-backend` on startup) with subject `["incidents.feedback.submitted.v1"]`.
- Published two `BusinessFactEnvelope` (`incidents.feedback.submitted`, `event_version=1`, including `submitted_at`) events over live `nats://127.0.0.1:4222`:
  - `verified_by_engineer: true` (`inc-e2e-verified-2bedc9f6`): **indexed in Qdrant `incident_cases` (`verified_indexed_in_qdrant: true`)**.
  - `verified_by_engineer: false`: **rejected (`unverified_rejected_from_qdrant: true`)** — live memory-poisoning guard confirmed.
- Synthetic test point deleted afterward (`cleaned_up_points: 1`); `runbooks` retained `32` points.

## 3. Honest Warnings & Scope Notes

1. **Qdrant minor-version warning:** `qdrant-client 1.20.1` emits `Qdrant client version 1.20.1 is incompatible with server version 1.16.3. Major versions should match and minor version difference must not exceed 1.` Follow-up: align server image tag (`>= 1.19`) or pin `qdrant-client`.
2. **JWT-authenticated human endpoints not executed live in Docker:** `POST /api/v1/auth/login` with `IAM_BOOTSTRAP_USERNAME` / `IAM_BOOTSTRAP_PASSWORD` from `env/core.env` returned `HTTP 401 Invalid credentials` because `it-admin` in MongoDB already has `mustChangePassword: false` (password was rotated interactively). Authentication was never bypassed and `it-admin` was never reset. Human-authenticated Incident/Maintenance/Asset-unlock flows (`confirm`, `ticket-draft`, `maintenance-activities`, compensating rollback, `Idempotency-Key`, manual unlock, `resolve`, `close`, `feedback` REST trigger) are covered by `core-backend` Jest (`190/190` suites, `1,090/1,090` tests).
3. **Real-dataset eval gate:** Remains honestly blocked (`gate_passed=false`) pending SMD/LogHub threshold and window-slicing calibration; see [`eval-real-datasets-benchmark.md`](eval-real-datasets-benchmark.md).

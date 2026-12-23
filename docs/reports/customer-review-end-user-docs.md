# Customer End-User Documentation Review Report

**Reviewer:** `Customer End-User Reviewer` subagent (`9401c145-c118-4445-a97a-f91737b7db7a`), acting as a Data Center SRE & Operations customer.  
**Target:** `docs/END-USER-GUIDE.md`  
**Cross-checked against:** `monitoring-incident-v1.openapi.yaml`, `maintenance-v1.openapi.yaml`, `core-api-baseline.openapi.yaml`, `Makefile`, `incidents.controller.ts`, `maintenance.controller.ts`, `monitoring.controller.ts`, `retriever.py`, `feedback_consumer.py`.  
**Initial Usability Score:** **6 / 10** — Strong architecture & safety summary; needed request-body schemas, auth env vars, enum tables, Ticket bridge, `VERIFYING` trigger, SSE details, and honest operational caveats to serve as a day-1 SRE reference.

## Resolution Matrix

| # | Severity | Finding | Resolution |
| --- | --- | --- | --- |
| 1 | High | Missing Ticket bridge for required `ticket_id` | Added `POST /api/v1/tickets/from-reviewed-draft` / `POST /api/v1/tickets` link and a schema-valid `POST /api/v1/maintenance-activities` curl example. |
| 2 | High | Told operators to "manually unlock" assets with zero instructions | Checked `asset-topology` controllers: confirmed no public HTTP unlock route exists yet; documented that gap honestly in Sections 2 and 5. |
| 3 | High | Missing request-body fields & `ticket-draft` OpenAPI drift (`REMEDIATING`) | Added `Status` and `Key Params / Body` columns for every endpoint in `END-USER-GUIDE.md`, and updated `monitoring-incident-v1.openapi.yaml` to include `REMEDIATING`. |
| 4 | High | Misleading "schedule a Maintenance Activity" wording | Reworded to "create a `PLANNED` Maintenance Activity" and noted no calendar scheduling fields exist yet. |
| 5 | High | Undisclosed non-transactional asset locking on `start()` | Added explicit operational warning in Section 2 explaining partial-lock behavior if asset *N* fails. |
| 6 | Medium | Static bearer tokens vs JWT note & env var names omitted | Added `MONITORING_GRAFANA_WEBHOOK_TOKEN` and `MONITORING_SRE_AGENT_TOKEN` explicitly in Sections 1 and 3. |
| 7 | Medium | `Idempotency-Key` omitted on Grafana webhook & unclear absence on Maintenance | Added `Idempotency-Key` note for Grafana ingress (`409` on mismatch) and stated Maintenance endpoints do not accept it. |
| 8 | Medium | Inconsistent feedback Qdrant gating between Sections 1 and 5 | Unified all 3 gates (`verified_by_engineer: true`, `label != "false_positive"`, non-empty `confirmed_root_cause`) in both sections. |
| 9 | Medium | Missing `investigation_runs`, `maintenance_activity_ids`, `recovery_observed`, `ticket_id` in `IncidentDetail` | Added all missing fields to the `GET /api/v1/incidents/{incident_id}` row and Section 1 step 3. |
| 10 | Medium | Missing consolidated enum tables | Added a dedicated **Enums** subsection in Section 3 covering all 10 enums. |
| 11 | Medium | `VERIFYING` auto-transition trigger unexplained | Documented automatic transition from `OPEN`/`INVESTIGATING`/`REMEDIATING` when all linked alerts resolve (and clearing `recovery_observed` on re-fire). |
| 12 | Medium | SSE event types, 25s heartbeat & 200-event replay cap omitted | Added all 7 event types, `heartbeat`, 200-event replay cap, and "refresh via REST on reconnect". |
| 13 | Medium | OpenAPI missing `404`/`409` on `/severity` and `400`/`401`/`404`/`409` on `/investigations`; error envelope drift note | Documented status codes and error envelope discrepancy clearly in `END-USER-GUIDE.md` and aligned `monitoring-incident-v1.openapi.yaml`. |
| 14 | Low | Inconsistent HTTP status codes in tables | Added explicit `Status` column across all endpoint rows. |
| 15 | Low | Pagination params (`cursor`, `page_size`) & `X-Request-Id` omitted | Added pagination & correlation header note at top of Section 3. |
| 16 | Low | Extra Makefile targets (`up`/`down`, `compact-local`/`compact-r2`), `QDRANT_URL` override & `promote` precondition omitted | Updated Section 4 table and CLI notes. |
| 17 | Low | Default base URL buried inside curl | Stated `http://localhost:3000` in document header. |
| 18 | Low | `POST /investigate` no-body + blocked after `REMEDIATING` warning | Added explicit note in Sections 1 and 3. |

## Follow-Up Product Backlog (Out of Scope for Docs-Only Fix)

1. Expose a dedicated audited HTTP endpoint in `core-backend` (`asset-topology`) to manually transition an asset from `MAINTENANCE` back to `ACTIVE` after an aborted maintenance activity.
2. Add transactional/compensating rollback if locking asset *N* fails during `MaintenanceActivityUseCases.start()`.
3. Align `core-backend` Zod validation error item shape (`path` vs `field[]`) with `core-api-baseline.openapi.yaml` and OpenAPI `ServiceAccessToken` `bearerFormat`.

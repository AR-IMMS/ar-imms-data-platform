# Phase 3 E2E Verification Report — Live Qdrant & Gemini 2.5 Flash

- **Date:** 2026-12-20 (UTC)
- **Components Verified:** `ar-imms-qdrant` (`qdrant/qdrant:v1.13.6` on `127.0.0.1:6333`), `KnowledgeIndexer`, `KnowledgeRetriever` (Hybrid Dense + Sparse RRF + hard metadata pre-filter + abstain guard), `SnapshotBuilder` (`v1`/`v2`), `arimms_dp` (6-block pipeline), `ai-runtime` (`LangGraph` <= 2 rounds), `GeminiLLMProvider` (`gemini-2.5-flash`).
- **Secrets Handling:** API key injected strictly via ephemeral shell env var `GEMINI_API_KEY`; zero credentials persisted in repo files or logs.

## 1. Live Qdrant Indexing & Snapshot

- Runbooks directory: `definitions/runbooks/*.md` (8 industry-standard runbooks modeled on `prometheus-operator/runbooks`, Google SRE Book, Uptime Institute, and OTel troubleshooting docs; no PDU/`powered_by`).
- Result: `IndexStats(collection='runbooks', upserted=32)`
- Immutable snapshot created: `runbooks-1834541875711035-2026-12-20-17-33-21.snapshot`
- Warning observed (non-blocking): `qdrant-client==1.20.1` vs server `1.13.6` minor-version warning. Align server/client image tag in follow-up hardening if desired.

## 2. E2E Scenarios

| Scenario | Condition | Status | Latency | Hypotheses | Citations / Checklist | Verified |
|---|---|---|---|---|---|---|
| **A — Cooling Degradation (Live LLM + Live Qdrant)** | `asset:srv-01` temp `91.5` vs `T-24h` baseline `51.2`, Drain3 thermal burst logs, `rack:r1` + uninstrumented `asset:crac-01` (`cooled_by`) | `ok` | `2.69s` | `['rack:r1', 'asset:crac-01', 'asset:srv-01']` | `rb-rack-cooling-thermal` / 5 steps / 3 verified `evidence_refs` | **PASS** |
| **B — Forced LLM Timeout** | Same snapshot & Qdrant with LLM raising `TimeoutError` | `degraded` | <1s | `['rack:r1', 'asset:crac-01', 'asset:srv-01']` | Deterministic findings + RCA + `evidence_refs` preserved | **PASS** |
| **C — Unknown Exotic Fault** | Empty telemetry + query `"quantum flux capacitor hyperspace drift"` | `abstain` | <1s | `[]` | Round 2 expanded (`snap-e2e-live-unk-01-v2`), `checklist=[]`, zero hallucination | **PASS** |

## 3. Sample Synthesized Output (Scenario A)

> Incident `e2e-live-cool-01` ("Rack overheating thermal fan rpm CRAC degradation") involves severe thermal elevation on `asset:srv-01`, where `host.thermal.max_temp_c` observed `91.5` compared to a baseline of `51.2` starting at `2026-12-20T09:00:00Z`. Logs on `asset:srv-01` indicate rack crac overheating thermal throttling fan rpm patterns. RCA hypotheses point to `rack:r1`, `asset:crac-01`, and `asset:srv-01`.

## 4. Notable Bug Caught & Fixed During Phase 3

- `import-linter` caught a transitive import `ai_runtime -> snapshot_builder.provider -> storage.store`. Resolved cleanly via Dependency Inversion (`contracts.v1.ports.SnapshotProviderPort` + `snapshot_builder.server` composition root).
- Initial `min_lexical_overlap=0.15` allowed a single incidental word (`"drift"` matching `"NTP drift"`) to return a false-positive runbook on an unknown exotic query. Raised to `0.30` in `src/knowledge/retriever.py`, restoring strict abstention.

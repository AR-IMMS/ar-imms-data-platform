---
doc_id: rb-security-agent-token-revoked
title: Telemetry Agent Authentication Failure or Token Revoked
domain: security
asset_types: [NODE, SERVER, AGENT]
services: [telemetry-agent, fleet-manager, otlp-ingress]
metric_names: [agent_heartbeat_age_seconds]
signal_patterns: ["401 unauthorized", "403 forbidden", "token revoked", "agent certificate revoked"]
related_runbook_ids: [rb-stale-missing-telemetry, rb-security-tls-cert-expired]
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: internal://ar-imms/runbooks/rb-security-agent-token-revoked
---

## Symptoms

- `telemetry-agent` fails enrollment, heartbeat, or OTLP push with `401 Unauthorized` or `403 Forbidden`.
- Node telemetry goes stale in monitoring even though the host OS and workloads remain healthy.
- Audit logs record agent revocation, uninstall event, or failed credential rotation.

## Diagnostic Steps

- Check `fleet-manager` agent registry status (`ACTIVE`, `REVOKED`, `UNINSTALLED`, or `STALE`).
- Verify whether the node was recently re-imaged, uninstalled, or targeted by a security revocation action.
- Inspect ingress/gateway logs for malformed, expired, or mismatched client certificates or tokens.

## Safe Remediation Checklist

- Do not re-enable a revoked agent token without confirming why it was revoked in audit logs.
- If the revocation was legitimate (e.g., OS reinstall), re-enroll the host using a fresh bootstrap token.
- Confirm heartbeats and telemetry resume with expected `node_id` labels and audit trail recorded.

## Escalation

- Escalate to security operations immediately if unauthorized enrollment attempts or unexpected revocations occur.

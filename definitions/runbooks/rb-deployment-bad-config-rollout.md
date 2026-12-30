---
doc_id: rb-deployment-bad-config-rollout
title: Bad Deployment or Fleet Config Rollout Causing Regression
domain: deployment_change
asset_types: [WORKLOAD, NODE, SERVER]
services: [fleet-manager, core-backend, telemetry-agent]
metric_names: [http_requests_errors_ratio, process_restarts_total]
signal_patterns: ["rollout failed", "config reload error", "crashloop", "regression after deploy"]
related_runbook_ids: [rb-service-latency-error-spike, rb-container-oom-killed]
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: internal://ar-imms/runbooks/rb-deployment-bad-config-rollout
---

## Symptoms

- Error rates, restart counts, or telemetry ingestion gaps jump within minutes of a new deployment or collector config rollout.
- Regression is isolated to the canary/wave subset receiving the new version or configuration digest.
- Startup logs show invalid config keys, missing env vars, or schema mismatches.

## Diagnostic Steps

- Correlate incident onset timestamp against recent deployments and `fleet-manager` rollout wave history.
- Compare error metrics and config digests between affected wave nodes and untouched control nodes.
- Inspect startup logs from failed instances for missing secrets, bad syntax, or incompatible API versions.

## Safe Remediation Checklist

- Pause the active rollout wave immediately through operator controls before wider blast radius occurs.
- Roll back to the last known good release or configuration digest after operator approval.
- Confirm error rates, latency, and telemetry freshness return to pre-change baseline across all affected nodes.

## Escalation

- Escalate to the release owner and attach the offending rollout ID, config diff, and snapshot URI.

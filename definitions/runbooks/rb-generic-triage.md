---
id: rb-generic-triage
title: General Multi-Signal Incident Triage Checklist
scenarios: [generic, mixed_symptoms, unknown_fault]
symptoms: [firing alert, degraded service, warning alert, unclassified anomaly]
asset_types: [WORKLOAD, NODE, PDU, RACK, ROOM, SITE]
steps:
  - step_id: verify-affected-asset-and-blast-radius
    title: Confirm affected assets and downstream dependents in the Asset Graph blast radius
    risk: LOW
  - step_id: cross-check-logs-and-traces
    title: Review error templates and failing trace spans around the earliest alert onset time
    risk: LOW
  - step_id: apply-targeted-operator-mitigation
    title: Prepare a Ticket and execute conservative restart or rollback steps under human approval
    risk: MEDIUM
  - step_id: observe-post-mitigation-recovery
    title: Wait for firing alerts to resolve and telemetry freshness to hold steady before closing
    risk: LOW
---
# General Multi-Signal Incident Triage Checklist

Standard human-in-the-loop incident triage checklist when no specialized failure mode dominates.

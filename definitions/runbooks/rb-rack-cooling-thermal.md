---
doc_id: rb-rack-cooling-thermal
title: Rack Thermal Escalation and CRAC Cooling Degradation
asset_types: [COOLING, RACK, ROOM, SERVER, NODE]
services: []
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: https://journal.uptimeinstitute.com/the-making-of-a-good-method-of-procedure/
---

## Symptoms

- Multiple servers inside the same rack (`contains`) show correlated temperature rises (`host.thermal.max_temp_c`), fan RPM surges, or thermal throttling logs.
- Topology PageRank ranks the shared `rack:*` or uninstrumented `asset:crac-*` (`cooled_by`) node in the Top 2 root cause hypotheses.

## Diagnostic Steps

- Check whether affected servers belong to the same rack and share a `cooled_by` cooling unit.
- Inspect physical airflow, blocked vents, filter maintenance events, and CRAC supply/return temperatures on site.
- Verify whether the cooling alert correlates with ambient room temperature changes.

## Safe Remediation Checklist

- Do not assume an uninstrumented CRAC unit is healthy; dispatch a field technician to inspect the unit and rack airflow.
- Shift or cap non-critical compute workloads away from overheating racks with operator approval.
- Confirm server inlet/die temperatures fall back into safe operating bands and fan RPM stabilizes before closing.

## Escalation

- Escalate immediately to facilities/DC ops if temperatures approach hardware shutdown thresholds or redundant cooling fails.

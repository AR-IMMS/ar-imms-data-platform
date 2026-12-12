---
id: rb-host-resource-pressure
title: Host Thermal, Power (PDU), or Node Resource Pressure Check
scenarios: [SCN-00, SCN-04, host_pressure, thermal_warning, power_anomaly]
symptoms: [host cpu load high, thermal temperature elevated, pdu overload, disk saturation, host unavailability]
asset_types: [NODE, PDU, RACK]
steps:
  - step_id: inspect-host-and-pdu-metrics
    title: Verify host load average, thermal readings, and upstream PDU power draw if mapped
    risk: LOW
  - step_id: identify-top-consuming-workloads-on-node
    title: List workloads sharing the affected node via runs_on edges to isolate runaway processes
    risk: LOW
  - step_id: rebalance-or-throttle-node-workload
    title: Cordon or migrate non-critical workloads off the pressured host with operator approval
    risk: HIGH
  - step_id: verify-host-stability
    title: Confirm host load average and power/thermal telemetry remain steady before closure
    risk: LOW
---
# Host Thermal, Power (PDU), or Node Resource Pressure Check

Physical or virtual node exhaustion impacts every co-located workload along `runs_on` edges and may originate at shared rack power (`powered_by`).

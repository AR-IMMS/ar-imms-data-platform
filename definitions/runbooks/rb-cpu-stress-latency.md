---
id: rb-cpu-stress-latency
title: CPU Saturation & Tail Latency (p95/p99) Remediation
scenarios: [SCN-06, cpu_stress, latency_spike, high_cpu]
symptoms: [latency_p95_ms high, latency_p99_ms spike, cpu utilization high, throttling, slow traces, goroutine or worker saturation]
asset_types: [WORKLOAD, NODE]
steps:
  - step_id: correlate-latency-with-cpu-throttling
    title: Confirm whether p95/p99 trace duration spikes coincide with host or container CPU throttling
    risk: LOW
  - step_id: inspect-hot-trace-spans
    title: Inspect slow Tempo traces on the highest-ranked workload to distinguish internal lock/CPU work from downstream waits
    risk: LOW
  - step_id: relieve-cpu-contention-or-scale
    title: Drain noisy neighbor load or adjust CPU quota/concurrency limits under technician supervision
    risk: MEDIUM
  - step_id: validate-tail-latency-normalization
    title: Verify p95 request latency and CPU utilization return within normal baseline limits
    risk: LOW
---
# CPU Saturation & Tail Latency (p95/p99) Remediation

High tail latency accompanied by saturated CPU cores indicates compute contention rather than an upstream network outage.

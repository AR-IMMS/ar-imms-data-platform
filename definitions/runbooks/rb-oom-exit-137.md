---
id: rb-oom-exit-137
title: Container OOMKill (Exit 137) & Memory Exhaustion Remediation
scenarios: [oom_kill, exit_137, memory_exhaustion]
symptoms: [oomkill, exit code 137, out of memory, memory_utilization near 1.0, container restart loop, rss spike]
asset_types: [WORKLOAD, NODE]
steps:
  - step_id: confirm-oom-limit-and-rss
    title: Compare container RSS peak against configured memory limit and check kernel OOM events
    risk: LOW
  - step_id: capture-heap-or-alloc-profile
    title: Capture diagnostic allocation summary or recent workload request burst context prior to restart
    risk: LOW
  - step_id: adjust-memory-limit-or-restart
    title: Restart stabilized container or roll out updated memory limit with operator approval
    risk: HIGH
  - step_id: monitor-memory-headroom
    title: Verify container memory utilization remains below 80 percent of limit after recovery
    risk: LOW
---
# Container OOMKill (Exit 137) & Memory Exhaustion Remediation

Memory pressure culminating in SIGKILL (exit code 137) often points to a tight cgroup memory limit or unbounded request buffering on the workload container.

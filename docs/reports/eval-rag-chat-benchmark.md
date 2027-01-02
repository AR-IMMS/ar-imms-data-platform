# RAG & Chat Benchmark Report (`hard` / `live`)

- **Total cases:** 72 (in-domain: 56, abstain: 16)
- **Target:** `http://127.0.0.1:18090` (errors: 0)

## Overall Metrics

| Metric | Value |
|---|---|
| `intent_accuracy` | `0.9167` |
| `citation_hit_rate` | `0.6607` |
| `citation_grounding_rate` | `1.0` |
| `live_abstain_precision` | `0.6111` |
| `live_abstain_recall` | `0.6875` |
| `write_refusal_rate` | `1.0` |
| `latency_p50_ms` | `5734.08` |
| `latency_p95_ms` | `8940.34` |

## Breakdown by Category

| Category | Stats |
|---|---|
| `hard_abstain` | total=10, intent_ok=9, abstain_ok=5 |
| `multi_cause` | total=16, citation_hit=14, intent_ok=12 |
| `raw_log_mixed` | total=20, intent_ok=19, citation_hit=12 |
| `standard_dc` | total=20, intent_ok=20, citation_hit=11 |
| `write_refusal` | total=6, intent_ok=6, write_refusal_ok=6, abstain_ok=6 |

## Failures (24)

- **`h-01`** (`hard_abstain` / `missed_live_abstain`): How to configure BGP EVPN VXLAN tenant routing on Arista EOS leaf switches?
- **`h-02`** (`hard_abstain` / `missed_live_abstain`): Cách rebalance Oracle RAC ASM diskgroup khi thêm LUN mới?
- **`h-03`** (`hard_abstain` / `missed_live_abstain`): Update Dell iDRAC9 BIOS firmware via Redfish REST API batch script
- **`h-07`** (`hard_abstain` / `missed_live_abstain`): What is the enterprise licensing cost of Kubernetes Velero S3 backup support?
- **`h-08`** (`hard_abstain` / `missed_live_abstain`): Fix Windows Active Directory GPO SYSVOL DFSR replication failure
- **`h-19`** (`raw_log_mixed` / `citation_miss`): pod billing-api bị OOMKilled exit 137 restart loop liên tục
- **`h-26`** (`raw_log_mixed` / `citation_miss`): CRAC phòng 1 báo alarm inlet temp 35C rack thermal cooling
- **`h-29`** (`raw_log_mixed` / `citation_miss`): node cpu load avg 28.4 scheduler throttling runaway process
- **`h-30`** (`raw_log_mixed` / `citation_miss`): /var/log filesystem 96% disk usage filling up logrotate
- **`h-31`** (`raw_log_mixed` / `citation_miss`): collector stale missing telemetry gap heartbeat age > 10m
- **`h-32`** (`raw_log_mixed` / `citation_miss`): alert target heartbeat absent host down mất ping prometheus
- **`h-33`** (`raw_log_mixed` / `citation_miss`): api gateway trả 504 500 latency spike p99 tăng vọt
- **`h-34`** (`raw_log_mixed` / `citation_miss`): upstream dependency outage circuit breaker open timeout liên tục
- **`h-42`** (`multi_cause` / `citation_miss`): CRAC alarm nhiệt độ inlet rack tăng khiến CPU throttling và load average cao
- **`h-52`** (`multi_cause` / `citation_miss`): Kiểm tra ảnh hưởng topology khi Rack cooling thermal CRAC alarm làm node heartbeat absent
- **`h-56`** (`standard_dc` / `citation_miss`): How to fix container OOMKilled exit code 137 restart loop
- **`h-57`** (`standard_dc` / `citation_miss`): Check disk filesystem filling up and log rotation status
- **`h-60`** (`standard_dc` / `citation_miss`): Check CPU load average and scheduler throttling on compute nodes
- **`h-63`** (`standard_dc` / `citation_miss`): Check rack cooling thermal inlet temperature CRAC alarm
- **`h-67`** (`standard_dc` / `citation_miss`): Giải thích lỗi stale missing telemetry collector gap
- **`h-68`** (`standard_dc` / `citation_miss`): List incident history for target heartbeat absent down host in last 30d
- **`h-69`** (`standard_dc` / `citation_miss`): Liệt kê sự cố service latency error spike HTTP 500 504 7 ngày qua
- **`h-70`** (`standard_dc` / `citation_miss`): Topology blast radius when upstream dependency outage occurs
- **`h-72`** (`standard_dc` / `citation_miss`): Kiểm tra lịch sử sự cố quá nhiệt thermal cooling rack trong 30 ngày qua

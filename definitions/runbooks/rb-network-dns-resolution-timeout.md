---
doc_id: rb-network-dns-resolution-timeout
title: DNS Resolution Timeout and Upstream Lookup Failures
domain: network
asset_types: [NODE, SERVER, WORKLOAD, NETWORK]
services: [coredns, dns, systemd-resolved]
metric_names: [coredns_dns_requests_total, coredns_forward_healthcheck_failures_total]
signal_patterns: ["no such host", "i/o timeout", "SERVFAIL", "temporary failure in name resolution"]
related_runbook_ids: [rb-dependency-outage, rb-network-packet-drop-rx-errors]
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: internal://ar-imms/runbooks/rb-network-dns-resolution-timeout
---

## Symptoms

- Multiple unrelated services simultaneously emit `no such host`, `SERVFAIL`, or `temporary failure in name resolution`.
- Outbound HTTP/DB connection setup stalls in 5-second increments due to DNS retry timeouts.
- CoreDNS or local resolver error rates spike across the cluster or datacenter zone.

## Diagnostic Steps

- Compare internal service-discovery resolution against external upstream DNS forwarding latency.
- Check conntrack table utilization and UDP packet drop counters on resolver nodes.
- Verify whether `/etc/resolv.conf`, CoreDNS configmap, or firewall rules changed recently.

## Safe Remediation Checklist

- Confirm upstream DNS forwarder reachability from a healthy diagnostic node.
- Roll back any recent DNS zone or CoreDNS configuration change through approved change control.
- Verify DNS query latency returns below baseline and error rate drops near zero across affected zones.

## Escalation

- Escalate immediately to platform networking if all nodes in a site lose DNS resolution simultaneously.

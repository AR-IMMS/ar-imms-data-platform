---
doc_id: rb-network-packet-drop-rx-errors
title: Network Packet Drops, RX/TX Errors, and Retransmit Storm
domain: network
asset_types: [NODE, SERVER, NETWORK]
services: []
metric_names: [node_network_receive_drop_total, node_network_transmit_drop_total, node_netstat_Tcp_RetransSegs]
signal_patterns: ["packet drop", "rx_dropped", "connection reset by peer", "retransmit"]
related_runbook_ids: [rb-service-latency-error-spike, rb-network-dns-resolution-timeout]
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: internal://ar-imms/runbooks/rb-network-packet-drop-rx-errors
---

## Symptoms

- `node_network_receive_drop_total` or `node_network_transmit_drop_total` increases sharply on a primary NIC.
- TCP retransmits climb, accompanied by intermittent `connection reset by peer` or elevated tail latency.
- Cross-node replication, gRPC streams, or heartbeats drop intermittently.

## Diagnostic Steps

- Determine whether drops are localized to one host/NIC or shared across multiple hosts on the same top-of-rack switch.
- Inspect NIC ring buffer drops, link speed/duplex negotiation, and MTU mismatch indicators.
- Correlate onset with high east-west bandwidth bursts (backups, image pulls, migrations) or switch maintenance.

## Safe Remediation Checklist

- Throttle non-critical bulk transfers sharing the saturated uplink.
- Check whether recent sysctl, CNI, or firewall rule changes affected socket buffers or conntrack limits.
- Engage network operations to verify optic/transceiver levels or reroute traffic before swapping cables.

## Escalation

- Escalate to NOC/network engineering if packet drops affect multiple nodes on the same rack switch or exceed 1%.

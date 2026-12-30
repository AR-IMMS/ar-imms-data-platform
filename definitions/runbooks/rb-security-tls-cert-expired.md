---
doc_id: rb-security-tls-cert-expired
title: TLS Certificate Expiry or mTLS Handshake Failure
domain: security
asset_types: [NODE, SERVER, WORKLOAD, SECURITY]
services: [nginx, traefik, otlp-ingress, fleet-manager, core-backend]
metric_names: [probe_ssl_earliest_cert_expiry]
signal_patterns: ["certificate has expired", "x509", "bad certificate", "tls handshake error"]
related_runbook_ids: [rb-security-agent-token-revoked, rb-dependency-outage]
env: prod
valid_from: "2026-01-01T00:00:00Z"
valid_to: null
source_uri: internal://ar-imms/runbooks/rb-security-tls-cert-expired
---

## Symptoms

- Telemetry agents, ingress gateways, or service-to-service clients fail with `x509: certificate has expired` or `remote error: tls: bad certificate`.
- `probe_ssl_earliest_cert_expiry` drops below zero or triggers warning alerts ahead of expiry.
- Multiple agents abruptly stop pushing OTLP metrics or control-plane heartbeats.

## Diagnostic Steps

- Inspect certificate `NotBefore`, `NotAfter`, SAN entries, and issuing CA chain on the failing endpoint.
- Check whether the failure stems from an expired leaf cert, expired intermediate/root CA, or clock skew (NTP drift).
- Review automated certificate renewal logs (cert-manager / ACME / internal CA bootstrap).

## Safe Remediation Checklist

- Confirm NTP time synchronization on both client and server hosts before rotating certificates.
- Renew or re-issue the expired certificate via the approved CA workflow without disabling TLS verification.
- Verify services reload the new cert cleanly and telemetry/heartbeats resume.

## Escalation

- Escalate to security/PKI on-call if an intermediate or root CA requires rotation or compromise is suspected.

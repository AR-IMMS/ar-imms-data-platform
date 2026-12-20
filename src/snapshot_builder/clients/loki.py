"""Read-only Loki HTTP API client for SnapshotBuilder."""

from __future__ import annotations

import json
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from contracts.common import EvidenceRef
from contracts.v1 import AssetGraphNodeV1, HorizonWindowV1
from snapshot_builder.clients.base import LogEntryRow


class LokiReadOnlyClient:
    """Queries Loki ``/loki/api/v1/query_range`` for micro-horizon error/context logs."""

    def __init__(
        self,
        base_url: str,
        *,
        limit: int = 1000,
        timeout_s: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.limit = limit
        self.timeout_s = timeout_s

    def fetch_logs(
        self,
        nodes: list[AssetGraphNodeV1],
        window: HorizonWindowV1,
    ) -> tuple[list[LogEntryRow], list[EvidenceRef]]:
        """Fetch logs filtered by instrumented ``node_id`` labels."""
        node_to_ref: dict[str, str] = {}
        for node in nodes:
            nid = node.labels.get("node_id") or node.labels.get("ar_imms.node_id")
            if nid:
                node_to_ref[nid] = node.ref
        if not node_to_ref:
            return [], []

        node_regex = "|".join(sorted(node_to_ref.keys()))
        logql = f'{{node_id=~"{node_regex}"}}'
        params = urlencode({
            "query": logql,
            "start": str(window.start_ms * 1_000_000),
            "end": str(window.end_ms * 1_000_000),
            "limit": str(self.limit),
            "direction": "forward",
        })
        url = f"{self.base_url}/loki/api/v1/query_range?{params}"
        req = Request(url, headers={"Accept": "application/json"}, method="GET")
        with urlopen(req, timeout=self.timeout_s) as resp:  # noqa: S310
            payload = json.loads(resp.read().decode("utf-8"))

        ref = EvidenceRef(
            source="loki",
            query_ref=logql,
            window_start_ms=window.start_ms,
            window_end_ms=window.end_ms,
        )
        rows: list[LogEntryRow] = []
        if payload.get("status") != "success":
            return rows, [ref]

        for stream in payload.get("data", {}).get("result", []):
            labels = {str(k): str(v) for k, v in stream.get("stream", {}).items()}
            nid = labels.get("node_id", "")
            asset_ref = node_to_ref.get(nid, f"node:{nid}" if nid else "unknown")
            service = labels.get("service_name") or labels.get("service") or ""
            severity = (labels.get("severity") or labels.get("level") or "INFO").upper()
            for ts_ns_str, body in stream.get("values", []):
                try:
                    ts_ms = int(ts_ns_str) // 1_000_000
                except (TypeError, ValueError):
                    continue
                rows.append(
                    LogEntryRow(
                        ts_ms=ts_ms,
                        asset_ref=asset_ref,
                        node_id=nid,
                        service=service,
                        severity=severity,
                        body=str(body),
                        trace_id=labels.get("trace_id", ""),
                    )
                )
        return rows, [ref]

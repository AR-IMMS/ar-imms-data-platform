"""Read-only Tempo HTTP API client for SnapshotBuilder."""

from __future__ import annotations

import json
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from contracts.common import EvidenceRef
from contracts.v1 import AssetGraphNodeV1, HorizonWindowV1
from snapshot_builder.clients.base import TraceSpanRow


class TempoReadOnlyClient:
    """Queries Tempo ``/api/search`` for micro-horizon trace summaries."""

    def __init__(
        self,
        base_url: str,
        *,
        limit: int = 200,
        timeout_s: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.limit = limit
        self.timeout_s = timeout_s

    def fetch_traces(
        self,
        nodes: list[AssetGraphNodeV1],
        window: HorizonWindowV1,
    ) -> tuple[list[TraceSpanRow], list[EvidenceRef]]:
        """Fetch trace summaries for workload/service nodes."""
        svc_to_ref: dict[str, str] = {}
        for node in nodes:
            svc = node.labels.get("service_name") or node.labels.get("service")
            if svc:
                svc_to_ref[svc] = node.ref
        if not svc_to_ref:
            return [], []

        svc_regex = "|".join(sorted(svc_to_ref.keys()))
        traceql = f'{{ resource.service.name =~ "{svc_regex}" }}'
        params = urlencode({
            "q": traceql,
            "start": str(window.start_ms // 1000),
            "end": str(max(window.start_ms // 1000 + 1, window.end_ms // 1000)),
            "limit": str(self.limit),
        })
        url = f"{self.base_url}/api/search?{params}"
        req = Request(url, headers={"Accept": "application/json"}, method="GET")
        with urlopen(req, timeout=self.timeout_s) as resp:  # noqa: S310
            payload = json.loads(resp.read().decode("utf-8"))

        ref = EvidenceRef(
            source="tempo",
            query_ref=traceql,
            window_start_ms=window.start_ms,
            window_end_ms=window.end_ms,
        )
        rows: list[TraceSpanRow] = []
        for trace in payload.get("traces", []):
            service = str(trace.get("rootServiceName") or "")
            asset_ref = svc_to_ref.get(service, f"workload:{service}" if service else "unknown")
            start_ns = int(trace.get("startTimeUnixNano") or 0)
            dur_ms = float(trace.get("durationMs") or 0.0)
            status = str(trace.get("status") or "STATUS_CODE_OK")
            rows.append(
                TraceSpanRow(
                    trace_id=str(trace.get("traceID") or ""),
                    asset_ref=asset_ref,
                    service=service,
                    start_ts_ms=start_ns // 1_000_000 if start_ns > 0 else window.start_ms,
                    duration_ms=dur_ms,
                    status_code=status,
                )
            )
        return rows, [ref]

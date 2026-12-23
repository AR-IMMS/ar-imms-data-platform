"""Read-only Prometheus HTTP API client for SnapshotBuilder."""

from __future__ import annotations

import json
import math
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from contracts.common import EvidenceRef
from contracts.v1 import AssetGraphNodeV1, HorizonWindowV1
from snapshot_builder.clients.base import MetricPointRow

DEFAULT_PROMQL_TEMPLATES: dict[str, str] = {
    "host.cpu.utilization": '1 - avg by (node_id, host_name) (rate(system_cpu_time_seconds_total{{state="idle", node_id=~"{node_regex}"}}[2m]))',
    "host.memory.utilization": 'avg by (node_id, host_name) (system_memory_utilization_ratio{{node_id=~"{node_regex}"}})',
    "service.red.error_rate": 'sum by (node_id, service) (rate(traces_spanmetrics_calls_total{{status_code="STATUS_CODE_ERROR", node_id=~"{node_regex}"}}[2m])) / clamp_min(sum by (node_id, service) (rate(traces_spanmetrics_calls_total{{node_id=~"{node_regex}"}}[2m])), 0.001)',
    "service.red.latency_p95_ms": '1000 * histogram_quantile(0.95, sum by (le, node_id, service) (rate(traces_spanmetrics_latency_bucket{{node_id=~"{node_regex}"}}[2m])))',
}


class PrometheusReadOnlyClient:
    """Queries Prometheus ``/api/v1/query_range`` strictly read-only."""

    def __init__(
        self,
        base_url: str,
        *,
        queries: dict[str, str] | None = None,
        timeout_s: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.queries = queries or DEFAULT_PROMQL_TEMPLATES
        self.timeout_s = timeout_s

    def fetch_metrics(
        self,
        nodes: list[AssetGraphNodeV1],
        window: HorizonWindowV1,
    ) -> tuple[list[MetricPointRow], list[EvidenceRef]]:
        """Execute configured PromQL range queries for nodes carrying ``node_id``."""
        node_to_ref: dict[str, str] = {}
        for node in nodes:
            nid = node.labels.get("node_id") or node.labels.get("ar_imms.node_id")
            if nid:
                node_to_ref[nid] = node.ref
        if not node_to_ref:
            return [], []

        node_regex = "|".join(sorted(node_to_ref.keys()))
        step_s = window.step_s or 15
        rows: list[MetricPointRow] = []
        refs: list[EvidenceRef] = []

        for metric_name, template in self.queries.items():
            promql = template.format(node_regex=node_regex)
            params = urlencode({
                "query": promql,
                "start": f"{window.start_ms / 1000:.3f}",
                "end": f"{window.end_ms / 1000:.3f}",
                "step": f"{step_s}s",
            })
            url = f"{self.base_url}/api/v1/query_range?{params}"
            req = Request(url, headers={"Accept": "application/json"}, method="GET")
            with urlopen(req, timeout=self.timeout_s) as resp:  # noqa: S310
                payload = json.loads(resp.read().decode("utf-8"))

            refs.append(
                EvidenceRef(
                    source="prometheus",
                    query_ref=promql,
                    window_start_ms=window.start_ms,
                    window_end_ms=window.end_ms,
                )
            )
            if payload.get("status") != "success":
                continue
            for series in payload.get("data", {}).get("result", []):
                labels = {str(k): str(v) for k, v in series.get("metric", {}).items()}
                nid = labels.get("node_id", "")
                asset_ref = node_to_ref.get(nid, f"node:{nid}" if nid else "unknown")
                for ts_sec, raw_val in series.get("values", []):
                    try:
                        val = float(raw_val)
                    except (TypeError, ValueError):
                        continue
                    if not math.isfinite(val):
                        continue
                    rows.append(
                        MetricPointRow(
                            ts_ms=int(float(ts_sec) * 1000),
                            asset_ref=asset_ref,
                            node_id=nid,
                            metric_name=metric_name,
                            value=val,
                            labels=labels,
                        )
                    )
        return rows, refs

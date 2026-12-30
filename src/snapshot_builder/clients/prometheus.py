"""Read-only Prometheus HTTP API client driven by YAML PromQL catalog."""

from __future__ import annotations

import json
import logging
import math
import os
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import yaml

from contracts.common import EvidenceRef
from contracts.v1 import AssetGraphNodeV1, HorizonWindowV1, MetricAvailabilityV1
from snapshot_builder.clients.base import MetricPointRow

logger = logging.getLogger(__name__)

DEFAULT_PROMQL_CATALOG_PATH = (
    Path(__file__).resolve().parents[3] / "definitions" / "metrics" / "promql_catalog.yaml"
)

DEFAULT_PROMQL_TEMPLATES: dict[str, str] = {
    "host.cpu.utilization": '1 - avg by (node_id, host_name) (rate(system_cpu_time_seconds_total{{state="idle", node_id=~"{node_regex}"}}[{rate_window}]))',
    "host.memory.utilization": 'avg by (node_id, host_name) (system_memory_utilization_ratio{{node_id=~"{node_regex}"}})',
    "service.red.error_rate": 'sum by (node_id, service) (rate(traces_spanmetrics_calls_total{{status_code="STATUS_CODE_ERROR", node_id=~"{node_regex}"}}[{rate_window}])) / clamp_min(sum by (node_id, service) (rate(traces_spanmetrics_calls_total{{node_id=~"{node_regex}"}}[{rate_window}])), 0.001)',
    "service.red.latency_p95_ms": '1000 * histogram_quantile(0.95, sum by (le, node_id, service) (rate(traces_spanmetrics_latency_bucket{{node_id=~"{node_regex}"}}[{rate_window}])))',
}


@dataclass(frozen=True)
class PromQLMetricSpec:
    """Declarative PromQL metric definition loaded from YAML catalog."""

    name: str
    group: str
    query: str
    unit: str = ""
    description: str = ""
    asset_types: tuple[str, ...] = field(default_factory=tuple)


def load_promql_catalog(
    path: Path | None = None,
    *,
    groups: list[str] | None = None,
) -> list[PromQLMetricSpec]:
    """Load PromQL definitions from ``PROMQL_CATALOG_PATH`` or the bundled YAML catalog."""
    env_path = os.environ.get("PROMQL_CATALOG_PATH", "").strip()
    catalog_path = path or (Path(env_path) if env_path else DEFAULT_PROMQL_CATALOG_PATH)
    allowed_groups = {g.strip().lower() for g in groups if g.strip()} if groups else None

    if not catalog_path.is_file():
        return [
            PromQLMetricSpec(name=name, group="default", query=tmpl)
            for name, tmpl in DEFAULT_PROMQL_TEMPLATES.items()
        ]

    raw = yaml.safe_load(catalog_path.read_text(encoding="utf-8")) or {}
    raw_groups = raw.get("groups") or {}
    specs: list[PromQLMetricSpec] = []
    for group_name, entries in raw_groups.items():
        if allowed_groups is not None and str(group_name).lower() not in allowed_groups:
            continue
        if not isinstance(entries, list):
            continue
        for item in entries:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "").strip()
            query = str(item.get("query") or "").strip()
            if not name or not query:
                continue
            asset_types = tuple(
                str(t).strip().upper() for t in (item.get("asset_types") or []) if str(t).strip()
            )
            specs.append(
                PromQLMetricSpec(
                    name=name,
                    group=str(group_name),
                    query=query,
                    unit=str(item.get("unit") or ""),
                    description=str(item.get("description") or ""),
                    asset_types=asset_types,
                )
            )
    return specs


class PrometheusReadOnlyClient:
    """Queries Prometheus ``/api/v1/query_range`` strictly read-only with YAML catalog support."""

    def __init__(
        self,
        base_url: str,
        *,
        queries: dict[str, str] | None = None,
        catalog_path: Path | None = None,
        groups: list[str] | None = None,
        rate_window: str = "2m",
        timeout_s: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.rate_window = rate_window
        self.timeout_s = timeout_s
        if queries is not None:
            self.specs = [
                PromQLMetricSpec(name=name, group="custom", query=tmpl)
                for name, tmpl in queries.items()
            ]
        else:
            self.specs = load_promql_catalog(catalog_path, groups=groups)
        self.queries = {spec.name: spec.query for spec in self.specs}
        self.last_availability: list[MetricAvailabilityV1] = []

    def fetch_metrics(
        self,
        nodes: list[AssetGraphNodeV1],
        window: HorizonWindowV1,
    ) -> tuple[list[MetricPointRow], list[EvidenceRef]]:
        """Execute configured PromQL range queries for nodes carrying ``node_id``."""
        rows, refs, _ = self.fetch_metrics_with_availability(nodes, window)
        return rows, refs

    def fetch_metrics_with_availability(
        self,
        nodes: list[AssetGraphNodeV1],
        window: HorizonWindowV1,
        *,
        groups: list[str] | None = None,
    ) -> tuple[list[MetricPointRow], list[EvidenceRef], list[MetricAvailabilityV1]]:
        """Execute PromQL queries and return explicit missing/error availability per metric."""
        node_to_ref: dict[str, str] = {}
        for node in nodes:
            nid = node.labels.get("node_id") or node.labels.get("ar_imms.node_id")
            if nid:
                node_to_ref[nid] = node.ref
        if not node_to_ref:
            self.last_availability = []
            return [], [], []

        allowed_groups = {g.strip().lower() for g in groups if g.strip()} if groups else None
        node_regex = "|".join(sorted(node_to_ref.keys()))
        step_s = window.step_s or 15
        rows: list[MetricPointRow] = []
        refs: list[EvidenceRef] = []
        availability: list[MetricAvailabilityV1] = []

        for spec in self.specs:
            if allowed_groups is not None and spec.group.lower() not in allowed_groups:
                continue
            promql = spec.query.format(node_regex=node_regex, rate_window=self.rate_window)
            params = urlencode({
                "query": promql,
                "start": f"{window.start_ms / 1000:.3f}",
                "end": f"{window.end_ms / 1000:.3f}",
                "step": f"{step_s}s",
            })
            url = f"{self.base_url}/api/v1/query_range?{params}"
            refs.append(
                EvidenceRef(
                    source="prometheus",
                    query_ref=promql,
                    window_start_ms=window.start_ms,
                    window_end_ms=window.end_ms,
                )
            )
            try:
                req = Request(url, headers={"Accept": "application/json"}, method="GET")
                with urlopen(req, timeout=self.timeout_s) as resp:  # noqa: S310
                    payload = json.loads(resp.read().decode("utf-8"))
            except Exception as exc:
                logger.warning("Prometheus query failed metric=%s error=%s", spec.name, type(exc).__name__)
                availability.append(
                    MetricAvailabilityV1(
                        metric_name=spec.name,
                        group=spec.group,
                        status="query_error",
                        series_count=0,
                        note=f"Lỗi truy vấn Prometheus cho metric '{spec.name}': {type(exc).__name__}",
                    )
                )
                continue

            if payload.get("status") != "success":
                availability.append(
                    MetricAvailabilityV1(
                        metric_name=spec.name,
                        group=spec.group,
                        status="query_error",
                        series_count=0,
                        note=f"Prometheus trả về trạng thái lỗi cho metric '{spec.name}'",
                    )
                )
                continue

            series_list = payload.get("data", {}).get("result", []) or []
            if not series_list:
                availability.append(
                    MetricAvailabilityV1(
                        metric_name=spec.name,
                        group=spec.group,
                        status="missing_no_series",
                        series_count=0,
                        note=f"Chưa có dữ liệu metric '{spec.name}' trong Prometheus",
                    )
                )
                continue

            point_count = 0
            for series in series_list:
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
                            metric_name=spec.name,
                            value=val,
                            labels=labels,
                        )
                    )
                    point_count += 1
            if point_count == 0:
                availability.append(
                    MetricAvailabilityV1(
                        metric_name=spec.name,
                        group=spec.group,
                        status="missing_no_series",
                        series_count=0,
                        note=f"Chưa có dữ liệu metric '{spec.name}' trong Prometheus",
                    )
                )
            else:
                availability.append(
                    MetricAvailabilityV1(
                        metric_name=spec.name,
                        group=spec.group,
                        status="present",
                        series_count=len(series_list),
                    )
                )

        self.last_availability = availability
        return rows, refs, availability

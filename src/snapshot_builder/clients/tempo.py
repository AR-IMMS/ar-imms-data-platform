"""Read-only Tempo HTTP API client for SnapshotBuilder."""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from typing import Any
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from contracts.common import EvidenceRef
from contracts.v1 import AssetGraphNodeV1, HorizonWindowV1
from snapshot_builder.clients.base import TraceSpanRow

logger = logging.getLogger(__name__)


def _otlp_attr_map(attrs: list[dict[str, Any]] | None) -> dict[str, Any]:
    """Flatten OTLP key/value attribute list into a simple Python dict."""
    out: dict[str, Any] = {}
    for item in attrs or []:
        key = str(item.get("key") or "")
        if not key:
            continue
        val_obj = item.get("value") or {}
        if "stringValue" in val_obj:
            out[key] = val_obj["stringValue"]
        elif "intValue" in val_obj:
            try:
                out[key] = int(val_obj["intValue"])
            except (TypeError, ValueError):
                out[key] = val_obj["intValue"]
        elif "doubleValue" in val_obj:
            try:
                out[key] = float(val_obj["doubleValue"])
            except (TypeError, ValueError):
                out[key] = val_obj["doubleValue"]
        elif "boolValue" in val_obj:
            out[key] = bool(val_obj["boolValue"])
    return out


def _normalize_otlp_status(raw_status: Any) -> str:
    """Normalize OTLP status.code (int or string) to STATUS_CODE_* string."""
    if isinstance(raw_status, dict):
        raw_code = raw_status.get("code")
    else:
        raw_code = raw_status
    if raw_code in (2, "2", "STATUS_CODE_ERROR", "ERROR"):
        return "STATUS_CODE_ERROR"
    if raw_code in (1, "1", "STATUS_CODE_OK", "OK"):
        return "STATUS_CODE_OK"
    return "STATUS_CODE_UNSET"


def _parse_otlp_trace_spans(
    payload: dict[str, Any],
    *,
    fallback_trace_id: str,
    svc_to_ref: dict[str, str],
    default_start_ms: int,
) -> list[TraceSpanRow]:
    """Parse Tempo OTLP trace JSON into TraceSpanRow entries with exact self_duration_ms."""
    raw_spans: list[dict[str, Any]] = []
    for batch in payload.get("batches", []) or []:
        res_attrs = _otlp_attr_map((batch.get("resource") or {}).get("attributes"))
        service = str(res_attrs.get("service.name") or "").strip()
        asset_ref = svc_to_ref.get(service, f"workload:{service}" if service else "unknown")
        scope_groups = (
            batch.get("scopeSpans")
            or batch.get("instrumentationLibrarySpans")
            or []
        )
        for group in scope_groups:
            for span in group.get("spans", []) or []:
                span_id = str(span.get("spanId") or "")
                parent_id = str(span.get("parentSpanId") or "")
                trace_id = str(span.get("traceId") or fallback_trace_id)
                try:
                    start_ns = int(span.get("startTimeUnixNano") or 0)
                except (TypeError, ValueError):
                    start_ns = 0
                try:
                    end_ns = int(span.get("endTimeUnixNano") or 0)
                except (TypeError, ValueError):
                    end_ns = 0
                dur_ms = max(0.0, (end_ns - start_ns) / 1_000_000.0) if end_ns > start_ns > 0 else 0.0
                span_attrs = _otlp_attr_map(span.get("attributes"))
                raw_http = span_attrs.get("http.response.status_code", span_attrs.get("http.status_code", 0))
                try:
                    http_status = int(raw_http or 0)
                except (TypeError, ValueError):
                    http_status = 0
                raw_spans.append(
                    {
                        "trace_id": trace_id,
                        "span_id": span_id,
                        "parent_span_id": parent_id,
                        "asset_ref": asset_ref,
                        "service": service,
                        "start_ts_ms": start_ns // 1_000_000 if start_ns > 0 else default_start_ms,
                        "duration_ms": dur_ms,
                        "status_code": _normalize_otlp_status(span.get("status")),
                        "http_status": http_status,
                    }
                )

    if not raw_spans:
        return []

    child_sum_by_parent: dict[tuple[str, str], float] = defaultdict(float)
    for item in raw_spans:
        if item["trace_id"] and item["parent_span_id"]:
            child_sum_by_parent[(item["trace_id"], item["parent_span_id"])] += float(item["duration_ms"])

    rows: list[TraceSpanRow] = []
    for item in raw_spans:
        child_sum = (
            child_sum_by_parent.get((item["trace_id"], item["span_id"]), 0.0)
            if item["trace_id"] and item["span_id"]
            else 0.0
        )
        self_ms = max(0.0, float(item["duration_ms"]) - child_sum)
        rows.append(
            TraceSpanRow(
                trace_id=item["trace_id"],
                span_id=item["span_id"],
                parent_span_id=item["parent_span_id"],
                asset_ref=item["asset_ref"],
                service=item["service"],
                start_ts_ms=item["start_ts_ms"],
                duration_ms=item["duration_ms"],
                self_duration_ms=self_ms,
                status_code=item["status_code"],
                http_status=item["http_status"],
            )
        )
    return rows


class TempoReadOnlyClient:
    """Queries Tempo ``/api/search`` and ``/api/traces/{id}`` for span-tree self-time parity."""

    def __init__(
        self,
        base_url: str,
        *,
        limit: int = 200,
        max_detail_traces: int = 25,
        timeout_s: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.limit = limit
        self.max_detail_traces = max(0, max_detail_traces)
        self.timeout_s = timeout_s

    def _fetch_trace_detail(
        self,
        trace_id: str,
        *,
        svc_to_ref: dict[str, str],
        default_start_ms: int,
    ) -> list[TraceSpanRow]:
        detail_url = f"{self.base_url}/api/traces/{quote(trace_id, safe='')}"
        req = Request(detail_url, headers={"Accept": "application/json"}, method="GET")
        with urlopen(req, timeout=self.timeout_s) as resp:  # noqa: S310
            payload = json.loads(resp.read().decode("utf-8"))
        return _parse_otlp_trace_spans(
            payload,
            fallback_trace_id=trace_id,
            svc_to_ref=svc_to_ref,
            default_start_ms=default_start_ms,
        )

    def fetch_traces(
        self,
        nodes: list[AssetGraphNodeV1],
        window: HorizonWindowV1,
    ) -> tuple[list[TraceSpanRow], list[EvidenceRef]]:
        """Fetch trace span trees (preserving span_id/parent_span_id/self_duration_ms)."""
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
        detail_fetched = 0
        seen_ids: set[str] = set()
        for trace in payload.get("traces", []):
            trace_id = str(trace.get("traceID") or "")
            service = str(trace.get("rootServiceName") or "")
            asset_ref = svc_to_ref.get(service, f"workload:{service}" if service else "unknown")
            start_ns = int(trace.get("startTimeUnixNano") or 0)
            start_ms = start_ns // 1_000_000 if start_ns > 0 else window.start_ms
            dur_ms = float(trace.get("durationMs") or 0.0)
            status = str(trace.get("status") or "STATUS_CODE_OK")

            if trace_id and trace_id not in seen_ids and detail_fetched < self.max_detail_traces:
                seen_ids.add(trace_id)
                detail_fetched += 1
                try:
                    detail_rows = self._fetch_trace_detail(
                        trace_id,
                        svc_to_ref=svc_to_ref,
                        default_start_ms=start_ms,
                    )
                    if detail_rows:
                        rows.extend(detail_rows)
                        continue
                except Exception as exc:
                    logger.warning(
                        "Tempo detail fetch failed for trace_id=%s (%s: %s); falling back to search summary",
                        trace_id,
                        type(exc).__name__,
                        exc,
                    )

            rows.append(
                TraceSpanRow(
                    trace_id=trace_id,
                    asset_ref=asset_ref,
                    service=service,
                    start_ts_ms=start_ms,
                    duration_ms=dur_ms,
                    status_code=status,
                )
            )
        return rows, [ref]

"""Read-only Loki HTTP API client for SnapshotBuilder."""

from __future__ import annotations

import json
import re
from typing import Any
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from contracts.common import EvidenceRef
from contracts.v1 import AssetGraphNodeV1, HorizonWindowV1
from snapshot_builder.clients.base import LogEntryRow

_FATAL_RE = re.compile(r"\b(FATAL|CRITICAL|PANIC)\b", re.IGNORECASE)
_ERROR_RE = re.compile(
    r"\b(ERROR|EXCEPTION|TRACEBACK|FAIL(?:ED|URE)?|TIMEOUT|REFUSED)\b",
    re.IGNORECASE,
)
_WARN_RE = re.compile(r"\bWARN(?:ING)?\b", re.IGNORECASE)

_LABEL_SEVERITY_MAP = {
    "ERR": "ERROR",
    "ERROR": "ERROR",
    "FATAL": "FATAL",
    "CRIT": "FATAL",
    "CRITICAL": "FATAL",
    "PANIC": "FATAL",
    "WARN": "WARN",
    "WARNING": "WARN",
    "INFO": "INFO",
    "DEBUG": "DEBUG",
    "TRACE": "TRACE",
}


def infer_log_severity(stream_labels: dict[str, Any], body: str) -> str:
    """Resolve log severity from Loki labels or fallback error/warn tokens in body.

    Prevents unlabeled streams from being silently labeled ``INFO`` and dropped by
    ``score_snapshot_logs``.
    """
    for key in ("severity", "level", "severity_text"):
        raw = str(stream_labels.get(key) or "").strip().upper()
        if raw:
            return _LABEL_SEVERITY_MAP.get(raw, raw)
    if _FATAL_RE.search(body):
        return "FATAL"
    if _ERROR_RE.search(body):
        return "ERROR"
    if _WARN_RE.search(body):
        return "WARN"
    return "INFO"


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
        """Fetch newest logs (backward direction) sorted ascending by timestamp."""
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
            # Backward ensures limit truncation keeps the latest burst logs at incident onset.
            "direction": "backward",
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
            for ts_ns_str, body in stream.get("values", []):
                try:
                    ts_ms = int(ts_ns_str) // 1_000_000
                except (TypeError, ValueError):
                    continue
                body_str = str(body)
                rows.append(
                    LogEntryRow(
                        ts_ms=ts_ms,
                        asset_ref=asset_ref,
                        node_id=nid,
                        service=service,
                        severity=infer_log_severity(labels, body_str),
                        body=body_str,
                        trace_id=labels.get("trace_id", ""),
                    )
                )
        rows.sort(key=lambda r: r.ts_ms)
        return rows, [ref]

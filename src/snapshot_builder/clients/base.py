"""Typed row models and read-only Protocols for SnapshotBuilder LGTM clients."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Protocol

from contracts.common import EvidenceRef
from contracts.v1 import AssetGraphNodeV1, HorizonWindowV1


@dataclass(frozen=True)
class MetricPointRow:
    """Single range-query metric sample tied to an Asset Graph node."""

    ts_ms: int
    asset_ref: str
    node_id: str
    metric_name: str
    value: float
    labels: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Convert to a PyArrow-ready row dict."""
        return {
            "ts_ms": self.ts_ms,
            "asset_ref": self.asset_ref,
            "node_id": self.node_id,
            "metric_name": self.metric_name,
            "value": float(self.value),
            "labels_json": json.dumps(self.labels, sort_keys=True),
        }


@dataclass(frozen=True)
class LogEntryRow:
    """Single log line fetched for the micro horizon."""

    ts_ms: int
    asset_ref: str
    node_id: str
    service: str
    severity: str
    body: str
    trace_id: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Convert to a PyArrow-ready row dict."""
        return {
            "ts_ms": self.ts_ms,
            "asset_ref": self.asset_ref,
            "node_id": self.node_id,
            "service": self.service,
            "severity": self.severity,
            "body": self.body,
            "trace_id": self.trace_id,
        }


@dataclass(frozen=True)
class TraceSpanRow:
    """Trace span fetched for the micro horizon (optional for infra-only nodes)."""

    trace_id: str
    asset_ref: str
    service: str
    start_ts_ms: int
    duration_ms: float
    status_code: str
    http_status: int = 0
    span_id: str = ""
    parent_span_id: str = ""
    self_duration_ms: float | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert to a PyArrow-ready row dict matching TRACES_SNAPSHOT_SCHEMA."""
        return {
            "trace_id": self.trace_id,
            "span_id": self.span_id,
            "parent_span_id": self.parent_span_id,
            "asset_ref": self.asset_ref,
            "service": self.service,
            "start_ts_ms": self.start_ts_ms,
            "duration_ms": float(self.duration_ms),
            "self_duration_ms": float(self.self_duration_ms) if self.self_duration_ms is not None else None,
            "status_code": self.status_code,
            "http_status": int(self.http_status),
        }


@dataclass(frozen=True)
class ChangeEventRow:
    """Deploy, config, or lifecycle change event overlapping the meso horizon."""

    ts_ms: int
    asset_ref: str
    event_type: str
    summary: str
    source: str = "system"

    def to_dict(self) -> dict[str, Any]:
        """Convert to a JSONL-serializable dict."""
        return {
            "ts_ms": self.ts_ms,
            "asset_ref": self.asset_ref,
            "event_type": self.event_type,
            "summary": self.summary,
            "source": self.source,
        }


class MetricsQueryClient(Protocol):
    """Read-only metrics range query adapter."""

    def fetch_metrics(
        self,
        nodes: list[AssetGraphNodeV1],
        window: HorizonWindowV1,
    ) -> tuple[list[MetricPointRow], list[EvidenceRef]]: ...


class LogsQueryClient(Protocol):
    """Read-only log query adapter."""

    def fetch_logs(
        self,
        nodes: list[AssetGraphNodeV1],
        window: HorizonWindowV1,
    ) -> tuple[list[LogEntryRow], list[EvidenceRef]]: ...


class TracesQueryClient(Protocol):
    """Read-only trace search adapter."""

    def fetch_traces(
        self,
        nodes: list[AssetGraphNodeV1],
        window: HorizonWindowV1,
    ) -> tuple[list[TraceSpanRow], list[EvidenceRef]]: ...


class EventsQueryClient(Protocol):
    """Read-only deploy/change events query adapter."""

    def fetch_events(
        self,
        nodes: list[AssetGraphNodeV1],
        window: HorizonWindowV1,
    ) -> tuple[list[ChangeEventRow], list[EvidenceRef]]: ...

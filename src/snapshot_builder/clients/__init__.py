"""Read-only telemetry query client protocols for SnapshotBuilder."""

from snapshot_builder.clients.base import (
    ChangeEventRow,
    EventsQueryClient,
    LogEntryRow,
    LogsQueryClient,
    MetricPointRow,
    MetricsQueryClient,
    TraceSpanRow,
    TracesQueryClient,
)
from snapshot_builder.clients.loki import LokiReadOnlyClient
from snapshot_builder.clients.prometheus import PrometheusReadOnlyClient
from snapshot_builder.clients.tempo import TempoReadOnlyClient

__all__ = [
    "ChangeEventRow",
    "EventsQueryClient",
    "LogEntryRow",
    "LogsQueryClient",
    "LokiReadOnlyClient",
    "MetricPointRow",
    "MetricsQueryClient",
    "PrometheusReadOnlyClient",
    "TempoReadOnlyClient",
    "TraceSpanRow",
    "TracesQueryClient",
]

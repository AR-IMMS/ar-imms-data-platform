"""Pure Protocol and in-memory payload container for SnapshotBuilder <-> ai_runtime DIP boundary."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol

from contracts.v1.investigation import InvestigationRequestV1
from contracts.v1.snapshot import EvidenceRequestV1, IncidentSnapshotV1


@dataclass(frozen=True)
class SnapshotDataV1:
    """In-memory telemetry payloads loaded from an IncidentSnapshotV1's artifact URIs."""

    metrics_meso: list[dict[str, Any]] = field(default_factory=list)
    metrics_macro_baseline: list[dict[str, Any]] = field(default_factory=list)
    logs_micro: list[dict[str, Any]] = field(default_factory=list)
    traces_micro: list[dict[str, Any]] = field(default_factory=list)
    change_events_meso: list[dict[str, Any]] = field(default_factory=list)


class SnapshotProviderPort(Protocol):
    """Dependency-inverted port allowing ``ai_runtime`` to stay storage-agnostic."""

    def build_v1(self, req: InvestigationRequestV1) -> tuple[IncidentSnapshotV1, SnapshotDataV1]: ...

    def build_v2(
        self,
        base_snapshot: IncidentSnapshotV1,
        evidence_req: EvidenceRequestV1,
    ) -> tuple[IncidentSnapshotV1, SnapshotDataV1]: ...

"""Immutable incident snapshot and Round-2 evidence expansion contracts (v1)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from contracts.common.base import VersionedModel
from contracts.common.evidence import EvidenceRef

ActiveEdgeKind = Literal["contains", "runs_on", "depends_on", "cooled_by"]
SnapshotNodeKind = Literal["site", "room", "rack", "asset", "workload"]
RequestedHorizon = Literal["6h", "24h"]
SnapshotSignalSource = Literal["metrics", "logs", "traces", "events"]


class AssetGraphNodeV1(BaseModel):
    """Frozen Asset Graph node inside an incident snapshot.

    Data Platform scope covers ``site -> room -> rack -> asset/server/cooling -> workload``
    and explicitly excludes PDU nodes in Phase 0.
    """

    ref: str = Field(..., min_length=1, description="Canonical asset_ref (e.g., 'asset:srv-01').")
    kind: SnapshotNodeKind = Field(..., description="Structural hierarchy kind.")
    id: str = Field(..., min_length=1, description="Local node identifier within its kind.")
    name: str = Field(..., description="Human-readable asset or workload name.")
    status: str = Field(default="ACTIVE", description="Lifecycle state at snapshot freeze time.")
    asset_type: str | None = Field(
        default=None,
        description="Optional physical/logical subtype (e.g., 'SERVER', 'COOLING').",
    )
    labels: dict[str, str] = Field(
        default_factory=dict,
        description="Identity and telemetry join labels (must carry node_id when instrumented).",
    )

    @field_validator("asset_type")
    @classmethod
    def reject_pdu_asset_type(cls, value: str | None) -> str | None:
        """Enforce Phase 0 scope boundary excluding PDU nodes from Data Platform graphs."""
        if value is not None and value.strip().upper() == "PDU":
            raise ValueError("PDU nodes are out of scope for Data Platform AssetGraphSnapshotV1")
        return value


class AssetGraphEdgeV1(BaseModel):
    """Directed edge restricted to the 4 active Data Platform RCA edge kinds."""

    id: str = Field(..., min_length=1, description="Edge identifier.")
    kind: ActiveEdgeKind = Field(
        ...,
        description="Active RCA relation kind (excludes powered_by in Phase 0).",
    )
    src_ref: str = Field(..., min_length=1, description="Source asset_ref.")
    dst_ref: str = Field(..., min_length=1, description="Destination asset_ref.")
    weight: float = Field(default=1.0, gt=0.0, description="Positive traversal weight.")
    source: Literal["derived", "explicit"] = Field(
        default="explicit",
        description="Whether the edge was derived from placement or declared explicitly.",
    )


class AssetGraphSnapshotV1(BaseModel):
    """Frozen subgraph snapshot captured at investigation time."""

    graph_version: str = Field(..., min_length=1, description="Upstream Asset Graph version hash.")
    generated_at: str = Field(..., min_length=1, description="ISO-8601 UTC snapshot timestamp.")
    nodes: list[AssetGraphNodeV1] = Field(default_factory=list)
    edges: list[AssetGraphEdgeV1] = Field(default_factory=list)


class HorizonWindowV1(BaseModel):
    """UTC epoch-millisecond window for one fixed lookback horizon."""

    start_ms: int = Field(..., ge=0, description="Inclusive window start (UTC epoch ms).")
    end_ms: int = Field(..., ge=0, description="Exclusive window end (UTC epoch ms).")
    step_s: int | None = Field(
        default=None,
        gt=0,
        description="Sampling resolution in seconds for metric range queries.",
    )

    @model_validator(mode="after")
    def validate_bounds(self) -> HorizonWindowV1:
        """Ensure start precedes end."""
        if self.end_ms <= self.start_ms:
            raise ValueError("HorizonWindowV1 end_ms must be greater than start_ms")
        return self


class SnapshotHorizonsV1(BaseModel):
    """Fixed Multi-Horizon Lookback windows (no change-point detection on fetch)."""

    micro: HorizonWindowV1 = Field(..., description="5-10m window around t_true_start for logs/traces.")
    meso: HorizonWindowV1 = Field(..., description="60m lookback window for 15s metrics and events.")
    macro: HorizonWindowV1 = Field(..., description="T-24h baseline slice matching the incident hour.")
    expanded: HorizonWindowV1 | None = Field(
        default=None,
        description="Optional Round-2 expanded horizon (6h or 24h) used in snapshot_version=2.",
    )


class SnapshotArtifactURIsV1(BaseModel):
    """File URIs pointing to heavy telemetry payloads stored alongside the manifest.

    Invariants: raw metrics/logs/traces MUST live in Parquet/JSONL artifacts on
    object storage (or LocalFS during offline tests), never embedded inside the
    manifest JSON.
    """

    metrics_meso_uri: str | None = Field(
        default=None,
        description="URI to meso-horizon metrics Parquet file.",
    )
    metrics_macro_baseline_uri: str | None = Field(
        default=None,
        description="URI to T-24h baseline metrics Parquet file.",
    )
    logs_micro_uri: str | None = Field(
        default=None,
        description="URI to micro-horizon error/context logs Parquet file.",
    )
    traces_micro_uri: str | None = Field(
        default=None,
        description="URI to micro-horizon traces Parquet file.",
    )
    change_events_meso_uri: str | None = Field(
        default=None,
        description="URI to meso-horizon deploy/change events JSONL file.",
    )


class IncidentSnapshotV1(VersionedModel):
    """Immutable black-box manifest shared identically by Online AI and Offline Eval."""

    snapshot_id: str = Field(..., min_length=1, description="Deterministic snapshot identifier.")
    snapshot_version: Literal[1, 2] = Field(
        default=1,
        description="Round number (1 = initial 3-horizon snapshot, 2 = expanded Round-2 snapshot).",
    )
    incident_id: str = Field(..., min_length=1, description="Owning incident identifier.")
    t_true_start_ms: int = Field(
        ...,
        ge=0,
        description="First alert startsAt minus fixed buffer (UTC epoch ms).",
    )
    buffer_seconds: int = Field(
        default=120,
        ge=0,
        description="Fixed pre-alert buffer compensating rule pending duration (seconds).",
    )
    horizons: SnapshotHorizonsV1
    asset_graph: AssetGraphSnapshotV1
    alerts: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Alert records attached to the incident when frozen.",
    )
    maintenance_windows: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Active/overlapping maintenance windows ({asset_ref, start_at, end_at}).",
    )
    artifacts: SnapshotArtifactURIsV1 = Field(default_factory=SnapshotArtifactURIsV1)
    source_queries: list[EvidenceRef] = Field(
        default_factory=list,
        description="Exact read-only LGTM/source queries executed to build this snapshot.",
    )
    missing_sources: list[str] = Field(
        default_factory=list,
        description="Sources that failed or returned empty data during capture.",
    )
    freshness_by_asset: dict[str, dict[str, Any]] = Field(
        default_factory=dict,
        description="Per-asset telemetry freshness assessment (ok | missing_data | not_applicable).",
    )
    sha256: str = Field(
        ...,
        min_length=1,
        description="Lowercase hex SHA-256 digest of the canonical manifest content.",
    )


class EvidenceRequestV1(VersionedModel):
    """Structured Round-2 expansion request emitted by the AI Guardrail.

    Invariants: hard-capped at ``round == 2`` and fixed expansion windows
    (``6h`` or ``24h``) to prevent unbounded fetching loops.
    """

    incident_id: str = Field(..., min_length=1, description="Incident requiring wider context.")
    base_snapshot_id: str = Field(..., min_length=1, description="Round-1 snapshot identifier.")
    round: Literal[2] = Field(
        default=2,
        description="Hard-capped expansion round (only Round 2 is permitted).",
    )
    missing_sources: list[SnapshotSignalSource] = Field(
        ...,
        min_length=1,
        description="Signal sources missing or inconclusive in Round 1.",
    )
    requested_horizon: RequestedHorizon = Field(
        ...,
        description="Fixed wider lookback window ('6h' or '24h').",
    )
    target_asset_refs: list[str] = Field(
        default_factory=list,
        description="Optional subset of asset_refs needing deeper lookback.",
    )
    reason: str = Field(..., min_length=1, description="Structured explanation for expansion.")

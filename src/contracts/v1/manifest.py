"""Release manifest and offline ground-truth contracts (v1)."""

from __future__ import annotations

from typing import Literal

from pydantic import Field

from contracts.common.base import VersionedModel


class ReleaseManifestV1(VersionedModel):
    """Immutable release manifest published to R2 for serving and instant rollback."""

    release_id: str = Field(..., min_length=1)
    alias: Literal["production", "shadow", "canary"] = "shadow"
    feature_set_hash: str = Field(..., min_length=1)
    model_uri: str | None = None
    qdrant_runbooks_collection: str = "runbooks"
    qdrant_incidents_collection: str = "incident_cases"
    qdrant_snapshot_id: str | None = Field(
        default=None,
        description="Immutable Qdrant collection snapshot identifier for reproducible eval.",
    )
    eval_metrics: dict[str, float] = Field(default_factory=dict)
    created_at: str = Field(..., min_length=1, description="ISO-8601 UTC creation timestamp.")


class GoldenCaseGroundTruthV1(VersionedModel):
    """Isolated ground-truth label for a golden IncidentSnapshotV1.

    Must ONLY be loaded by ``eval`` and ``storage.gt_reader``; forbidden from
    ``arimms_dp``, ``ai_runtime``, ``snapshot_builder``, and ``knowledge``.
    """

    snapshot_id: str = Field(..., min_length=1)
    is_normal_case: bool = False
    fault_type: str = Field(default="none")
    t_inject_ms: int | None = Field(default=None, ge=0)
    root_cause_asset_ref: str | None = None
    affected_asset_refs: list[str] = Field(default_factory=list)
    expected_runbook_ids: list[str] = Field(default_factory=list)
    should_abstain: bool = False

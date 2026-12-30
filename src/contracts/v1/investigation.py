"""Investigation request, engine output, RAG answer, and brief contracts (v1)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import Field, model_validator

from contracts.common.base import VersionedModel
from contracts.common.evidence import EvidenceRef


class InvestigationRequestV1(VersionedModel):
    """Command from core-backend requesting AI investigation for an OPEN incident."""

    incident_id: str = Field(..., min_length=1, description="Idempotent incident identifier.")
    investigation_id: str | None = Field(
        default=None,
        description="Specific Restate investigation run identifier for idempotent callbacks.",
    )
    asset_ref: str | None = Field(default=None, description="Primary root asset_ref if linked.")
    root_asset_ref: str | None = Field(
        default=None,
        description="Alias sent by core-backend InvestigationContextPayload.",
    )
    asset_refs: list[str] = Field(default_factory=list)
    blast_radius_asset_refs: list[str] = Field(default_factory=list)
    graph_version: str | None = Field(default=None)
    status: str | None = Field(default=None)
    window: dict[str, Any] | None = Field(default=None)
    severity: str = Field(default="warning", description="Current incident severity.")
    triggered_at: str | None = Field(default=None, description="ISO-8601 trigger timestamp.")
    lookback_minutes: int = Field(
        default=60,
        ge=1,
        le=1440,
        description="Meso lookback horizon in minutes (default 60m).",
    )
    title: str | None = Field(default=None, description="Incident title.")
    summary: str | None = Field(default=None, description="Optional incident summary.")
    alerts: list[dict[str, Any]] = Field(default_factory=list)
    topology: dict[str, Any] = Field(default_factory=dict)
    assets: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Bounded depth-2 subgraph nodes with telemetry.node_id join hints.",
    )
    edges: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Bounded subgraph edges (contains, runs_on, depends_on, cooled_by).",
    )
    maintenance_windows: list[dict[str, Any]] = Field(default_factory=list)
    callback_url: str | None = Field(
        default=None,
        description="Optional core-backend callback URL for async brief delivery.",
    )

    @model_validator(mode="after")
    def sync_root_asset_ref(self) -> InvestigationRequestV1:
        """Keep ``asset_ref`` populated when callers send core-backend's ``root_asset_ref``."""
        if self.asset_ref is None and self.root_asset_ref:
            self.asset_ref = self.root_asset_ref
        elif self.root_asset_ref is None and self.asset_ref:
            self.root_asset_ref = self.asset_ref
        return self


class AnomalyFindingV1(VersionedModel):
    """Normalized anomaly finding emitted by arimms_dp Fusion."""

    asset_ref: str = Field(..., min_length=1, description="Affected asset_ref.")
    signal_type: Literal["metric", "log", "trace", "event"]
    signal_name: str = Field(..., min_length=1, description="Metric, template, span, or event name.")
    onset_at: str = Field(..., min_length=1, description="ISO-8601 UTC onset timestamp (1s res for logs).")
    score: float = Field(..., ge=0.0, le=1.0, description="Unified anomaly score normalized to [0, 1].")
    causal_z: float | None = Field(
        default=None,
        description="Structured numeric causal Z-score/deviation magnitude for RCA weighting.",
    )
    deviation: str = Field(..., description="Human-readable deviation summary (e.g., 'z=6.2').")
    observed: float | str | None = None
    baseline: float | str | None = None
    suppressed: str | None = Field(
        default=None,
        description="Suppression tag such as 'maintenance' when inside an active window.",
    )
    evidence: EvidenceRef | None = None


class EvidenceBundleV1(VersionedModel):
    """Deterministic analysis bundle emitted by arimms_dp over an IncidentSnapshotV1."""

    incident_id: str = Field(..., min_length=1)
    snapshot_id: str | None = Field(
        default=None,
        description="Identifier of the frozen snapshot analyzed.",
    )
    findings: list[AnomalyFindingV1] = Field(default_factory=list)
    rca_hypotheses: list[dict[str, Any]] = Field(default_factory=list)
    missing_data: list[str] = Field(default_factory=list)
    not_applicable: list[str] = Field(default_factory=list)


class KnowledgeAnswerV1(VersionedModel):
    """Output of the Qdrant Hybrid Search RAG Agent."""

    abstained: bool = Field(
        default=False,
        description="True when no runbook or verified case meets retrieval threshold.",
    )
    abstain_reason: str | None = None
    citations: list[dict[str, Any]] = Field(default_factory=list)
    action_checklist: list[str] = Field(default_factory=list)


class IncidentBriefV1(VersionedModel):
    """Final verified diagnostic brief returned to core-backend and UI/MR clients.

    Invariants:
    - ``status`` is strictly ``ok | degraded | abstain``.
    - Claims must carry ``evidence_refs`` pointing into ``snapshot_id``.
    - LLM failures must fall back to ``degraded`` using deterministic ``arimms_dp`` output.
    """

    incident_id: str = Field(..., min_length=1)
    snapshot_id: str = Field(..., min_length=1, description="Frozen snapshot backing this brief.")
    status: Literal["ok", "degraded", "abstain"] = Field(
        ...,
        description="Outcome quality status: ok (LLM+RAG), degraded (deterministic fallback), abstain (insufficient).",
    )
    rag_abstained: bool = Field(
        default=False,
        description="True when Qdrant RAG found no matching runbook or verified incident case.",
    )
    abstain_reason: str | None = Field(
        default=None,
        description="Explicit reason when RAG or the overall brief abstained.",
    )
    summary: str = Field(..., min_length=1)
    hypotheses: list[dict[str, Any]] = Field(default_factory=list)
    timeline: list[AnomalyFindingV1] = Field(default_factory=list)
    checklist: list[str] = Field(default_factory=list)
    citations: list[dict[str, Any]] = Field(default_factory=list)
    evidence_refs: list[EvidenceRef] = Field(
        default_factory=list,
        description="Verifiable pointers back to snapshot artifacts, queries, or runbooks.",
    )
    missing_data: list[str] = Field(default_factory=list)
    worklog_draft: str = ""
    release_id: str | None = None

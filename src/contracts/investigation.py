from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from contracts.envelope import EvidenceRef


class InvestigationRequest(BaseModel):
    """Request payload for POST /v1/investigations (v2 + v1 core-backend compat)."""

    schema_version: str = Field(default="v2", alias="schema")
    incident_id: str
    asset_ref: str | None = None
    severity: str = "warning"
    triggered_at: str | None = None
    lookback_minutes: int = 30
    # v1 compatibility fields from core-backend InvestigationContextPayload
    title: str | None = None
    summary: str | None = None
    alerts: list[dict[str, Any]] = Field(default_factory=list)
    topology: dict[str, Any] = Field(default_factory=dict)
    maintenance_windows: list[dict[str, Any]] = Field(default_factory=list)
    callback_url: str | None = None
    ext: dict[str, Any] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}


class AnomalyFinding(BaseModel):
    """Normalized anomaly finding emitted by arimms_dp Block 5 Fusion."""

    asset_ref: str
    signal_type: Literal["metric", "log", "trace", "event"]
    signal_name: str
    onset_at: str
    score: float = Field(..., ge=0.0, le=1.0)
    deviation: str
    observed: float | str | None = None
    baseline: float | str | None = None
    suppressed: str | None = None
    evidence: EvidenceRef | None = None


class EvidenceBundle(BaseModel):
    """Output of Investigation Agent (Block 2)."""

    incident_id: str
    findings: list[AnomalyFinding] = Field(default_factory=list)
    rca_hypotheses: list[dict[str, Any]] = Field(default_factory=list)
    missing_data: list[str] = Field(default_factory=list)
    not_applicable: list[str] = Field(default_factory=list)


class KnowledgeAnswer(BaseModel):
    """Output of RAG Agent (Block 3)."""

    abstained: bool = False
    abstain_reason: str | None = None
    citations: list[dict[str, Any]] = Field(default_factory=list)
    action_checklist: list[str] = Field(default_factory=list)


class IncidentBrief(BaseModel):
    """Final verified brief returned to core-backend (Block 4)."""

    schema_version: str = Field(default="v1", alias="schema")
    incident_id: str
    status: Literal["completed", "degraded_fallback", "insufficient_evidence"]
    summary: str
    hypotheses: list[dict[str, Any]] = Field(default_factory=list)
    timeline: list[AnomalyFinding] = Field(default_factory=list)
    checklist: list[str] = Field(default_factory=list)
    citations: list[dict[str, Any]] = Field(default_factory=list)
    missing_data: list[str] = Field(default_factory=list)
    worklog_draft: str = ""
    release_id: str | None = None

    model_config = {"populate_by_name": True}

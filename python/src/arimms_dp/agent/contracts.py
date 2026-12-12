from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


CoverageStatus = Literal["ok", "partial", "stale", "missing_data"]
ChecklistRisk = Literal["LOW", "MEDIUM", "HIGH"]


class TelemetryTargetHints(BaseModel):
    model_config = ConfigDict(extra="allow")

    service_name: str | None = None
    host_name: str | None = None
    container_name: str | None = None


class ContextAsset(BaseModel):
    model_config = ConfigDict(extra="ignore")

    asset_ref: str = Field(min_length=1)
    asset_id: str | None = None
    type_code: str | None = None
    name: str | None = None
    telemetry: TelemetryTargetHints | None = None


class ContextEdge(BaseModel):
    model_config = ConfigDict(extra="ignore")

    edge_id: str | None = None
    src_asset_ref: str = Field(min_length=1)
    dst_asset_ref: str = Field(min_length=1)
    kind: Literal["contains", "runs_on", "depends_on", "powered_by", "cooled_by"]


class ContextAlert(BaseModel):
    model_config = ConfigDict(extra="ignore")

    alert_id: str | None = None
    fingerprint: str | None = None
    rule_uid: str | None = None
    signal_class: str | None = None
    asset_ref: str | None = None
    link_status: str | None = None
    severity: str | None = None
    status: str | None = None
    starts_at: str | None = None
    last_seen_at: str | None = None
    labels: dict[str, str] = Field(default_factory=dict)


class ContextWindow(BaseModel):
    model_config = ConfigDict(extra="ignore")

    start: str = Field(min_length=1)
    end: str = Field(min_length=1)


class InvestigationContext(BaseModel):
    """Context payload dispatched by core-backend to start a read-only SRE investigation."""

    model_config = ConfigDict(extra="ignore")

    investigation_id: str = Field(min_length=1)
    incident_id: str = Field(min_length=1)
    title: str = Field(min_length=1)
    severity: str = Field(min_length=1)
    status: str = Field(min_length=1)
    root_asset_ref: str | None = None
    asset_refs: list[str] = Field(default_factory=list)
    blast_radius_asset_refs: list[str] = Field(default_factory=list)
    graph_version: str | None = None
    assets: list[ContextAsset] = Field(default_factory=list)
    edges: list[ContextEdge] = Field(default_factory=list)
    alerts: list[ContextAlert] = Field(default_factory=list)
    window: ContextWindow


class CoverageMetadata(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: CoverageStatus
    last_sample_at: str | None = None
    staleness_s: float | None = Field(default=None, ge=0.0)
    reason: str | None = None


class ToolResponseEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid")

    data: Any
    coverage: CoverageMetadata
    truncated: bool = False
    query_ref: str = Field(min_length=1)


class InvestigationHypothesis(BaseModel):
    model_config = ConfigDict(extra="forbid")

    root_asset_ref: str = Field(min_length=1)
    confidence: float = Field(ge=0.0, le=1.0)
    summary: str = Field(min_length=1)
    evidence_refs: list[str] = Field(min_length=1)


class MissingDataFlag(BaseModel):
    model_config = ConfigDict(extra="forbid")

    asset_ref: str = Field(min_length=1)
    signal: str = Field(min_length=1)
    status: Literal["stale", "missing_data", "partial"]
    staleness_s: float | None = Field(default=None, ge=0.0)


class ChecklistDraftItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    step_id: str = Field(min_length=1)
    title: str = Field(min_length=1)
    runbook_ref: str | None = None
    risk: ChecklistRisk


class InvestigationCost(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tool_calls: int = Field(ge=0, le=12)
    prompt_tokens: int = Field(ge=0)
    completion_tokens: int = Field(ge=0)
    wall_clock_ms: int = Field(ge=0, le=60000)


class InvestigationReport(BaseModel):
    model_config = ConfigDict(extra="forbid")

    investigation_id: str = Field(min_length=1)
    model: str = Field(min_length=1)
    graph_version: str | None = None
    hypotheses: list[InvestigationHypothesis] = Field(default_factory=list)
    missing_data: list[MissingDataFlag] = Field(default_factory=list)
    checklist_draft: list[ChecklistDraftItem] = Field(default_factory=list)
    cost: InvestigationCost
    generated_at: str = Field(min_length=1)

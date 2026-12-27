"""Major v1 Scheduling Proposal Agent contracts (Inbound Tolerant, Outbound Strict).

Kept strictly independent of ``contracts.common.base.VersionedModel`` (which uses
``alias="schema"`` and an ``ext`` blob) so callbacks satisfy ``core-backend``'s
``z.strictObject`` and all 10 Data & API Contract Golden Rules.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def _ensure_utc_iso(value: str) -> str:
    """Validate an ISO-8601 timestamp with explicit timezone offset and normalize to UTC Z."""
    raw = value.strip()
    if not raw:
        raise ValueError("UTC timestamp must not be empty")
    parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("Timestamp must include explicit UTC offset or Z suffix")
    return parsed.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class SchedulingInboundModel(BaseModel):
    """Tolerant consumer base for inbound dispatch payloads from core-backend."""

    model_config = ConfigDict(extra="ignore")


class SchedulingOutboundModel(BaseModel):
    """Strict producer base for outbound callbacks and HTTP responses (no generic blobs)."""

    model_config = ConfigDict(extra="forbid")


class ProposalTriggerSource(StrEnum):
    ON_DEMAND = "ON_DEMAND"
    PROACTIVE_SCAN = "PROACTIVE_SCAN"
    PM_CONFLICT = "PM_CONFLICT"


class ProposalUrgency(StrEnum):
    ROUTINE = "ROUTINE"
    URGENT = "URGENT"


class ProposalCallbackMode(StrEnum):
    UPDATE_EXISTING = "UPDATE_EXISTING"
    CREATE_FROM_SCAN = "CREATE_FROM_SCAN"


class ProposalCallbackStatus(StrEnum):
    PROPOSED = "PROPOSED"
    ABSTAINED = "ABSTAINED"
    FAILED = "FAILED"


class SynthesisMode(StrEnum):
    LLM_RAG = "LLM_RAG"
    DETERMINISTIC_FALLBACK = "DETERMINISTIC_FALLBACK"
    ABSTAINED = "ABSTAINED"


class FallbackReasonCode(StrEnum):
    LLM_NOT_CONFIGURED = "LLM_NOT_CONFIGURED"
    LLM_UNAVAILABLE = "LLM_UNAVAILABLE"
    LLM_INVALID_OUTPUT = "LLM_INVALID_OUTPUT"


class GuardrailFindingCode(StrEnum):
    CHANGE_FREEZE_OVERLAP = "CHANGE_FREEZE_OVERLAP"
    REDUNDANCY_N_PLUS_1_LOSS = "REDUNDANCY_N_PLUS_1_LOSS"
    DIRECT_SCOPE_OVERLAP = "DIRECT_SCOPE_OVERLAP"
    BLAST_RADIUS_OVERLAP = "BLAST_RADIUS_OVERLAP"
    RACK_CONCURRENCY_EXCEEDED = "RACK_CONCURRENCY_EXCEEDED"
    OUTSIDE_PREFERRED_HOURS = "OUTSIDE_PREFERRED_HOURS"


class GuardrailSeverity(StrEnum):
    HARD_BLOCK = "HARD_BLOCK"
    SOFT_WARNING = "SOFT_WARNING"


class AlertSeverity(StrEnum):
    CRITICAL = "CRITICAL"
    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"


class GraphEdgeKind(StrEnum):
    CONTAINS = "contains"
    RUNS_ON = "runs_on"
    DEPENDS_ON = "depends_on"
    POWERED_BY = "powered_by"
    COOLED_BY = "cooled_by"


class WindowStatusFilter(StrEnum):
    SCHEDULED = "SCHEDULED"
    ACTIVE = "ACTIVE"


class SchedulingDispatchGraphNodeV1(SchedulingInboundModel):
    ref: str = Field(..., min_length=1)
    kind: str = Field(..., min_length=1)
    name: str = Field(..., min_length=1)
    status: str | None = Field(default="ACTIVE")
    asset_type: str | None = None


class SchedulingDispatchGraphEdgeV1(SchedulingInboundModel):
    src_ref: str = Field(..., min_length=1)
    dst_ref: str = Field(..., min_length=1)
    kind: GraphEdgeKind


class SchedulingDispatchGraphSnapshotV1(SchedulingInboundModel):
    graph_version: str = Field(..., min_length=1)
    nodes: list[SchedulingDispatchGraphNodeV1] = Field(default_factory=list)
    edges: list[SchedulingDispatchGraphEdgeV1] = Field(default_factory=list)


class PreferredHourWindowV1(SchedulingInboundModel):
    day_of_week: int = Field(..., ge=0, le=6)
    start_hhmm: str = Field(..., pattern=r"^([01]\d|2[0-3]):[0-5]\d$")
    end_hhmm: str = Field(..., pattern=r"^([01]\d|2[0-3]):[0-5]\d$")


class SchedulingDispatchPolicyV1(SchedulingInboundModel):
    preferred_hours: list[PreferredHourWindowV1] = Field(default_factory=list)
    max_concurrent_windows_per_rack: int = Field(default=2, ge=1)


class SchedulingDispatchFreezeV1(SchedulingInboundModel):
    freeze_id: str = Field(..., min_length=1)
    resolved_asset_refs: list[str] = Field(default_factory=list)
    starts_at_utc: str
    ends_at_utc: str

    @field_validator("starts_at_utc", "ends_at_utc")
    @classmethod
    def _validate_utc(cls, v: str) -> str:
        return _ensure_utc_iso(v)


class SchedulingDispatchWindowV1(SchedulingInboundModel):
    window_id: str = Field(..., min_length=1)
    resolved_asset_refs: list[str] = Field(default_factory=list)
    starts_at_utc: str
    ends_at_utc: str
    status: WindowStatusFilter

    @field_validator("starts_at_utc", "ends_at_utc")
    @classmethod
    def _validate_utc(cls, v: str) -> str:
        return _ensure_utc_iso(v)


class SchedulingProposalRequestV1(SchedulingInboundModel):
    """Frozen context dispatched from core-backend for On-Demand or PM Conflict proposal."""

    schema_version: Literal["1.0"] = "1.0"
    event_time_utc: str
    request_id: str = Field(..., min_length=1)
    trace_id: str | None = None
    callback_url: str | None = None
    dc_timezone: str = Field(default="Asia/Ho_Chi_Minh", min_length=1)
    proposal_id: str = Field(..., pattern=r"^prp-[A-Za-z0-9_-]+$", max_length=128)
    trigger_source: ProposalTriggerSource
    urgency: ProposalUrgency
    target_asset_refs: list[str] = Field(..., min_length=1, max_length=100)
    duration_minutes: int = Field(..., ge=5, le=1440)
    search_from_utc: str
    search_to_utc: str
    policy: SchedulingDispatchPolicyV1
    graph_snapshot: SchedulingDispatchGraphSnapshotV1
    active_change_freezes: list[SchedulingDispatchFreezeV1] = Field(default_factory=list)
    existing_windows: list[SchedulingDispatchWindowV1] = Field(default_factory=list)
    incident_id: str | None = None
    ticket_id: int | None = None
    pm_occurrence_id: str | None = None

    @field_validator("event_time_utc", "search_from_utc", "search_to_utc")
    @classmethod
    def _validate_utc(cls, v: str) -> str:
        return _ensure_utc_iso(v)


class SchedulingScanRecurringAlertV1(SchedulingInboundModel):
    alert_id: str = Field(..., min_length=1)
    asset_ref: str | None = None
    rack_id: str | None = None
    room_id: str | None = None
    rule_uid: str = Field(..., min_length=1)
    severity: AlertSeverity
    occurrence_count: int = Field(..., ge=1)
    last_seen_at_utc: str

    @field_validator("last_seen_at_utc")
    @classmethod
    def _validate_utc(cls, v: str) -> str:
        return _ensure_utc_iso(v)


class SchedulingScanUpcomingOccurrenceV1(SchedulingInboundModel):
    occurrence_id: str = Field(..., min_length=1)
    schedule_id: str = Field(..., min_length=1)
    title: str = Field(..., min_length=1)
    resolved_asset_refs: list[str] = Field(default_factory=list)
    scheduled_start_at_utc: str
    scheduled_end_at_utc: str
    status: str | None = Field(default="ACTIVE")

    @field_validator("scheduled_start_at_utc", "scheduled_end_at_utc")
    @classmethod
    def _validate_utc(cls, v: str) -> str:
        return _ensure_utc_iso(v)


class SchedulingScanRequestV1(SchedulingInboundModel):
    """Frozen context dispatched from core-backend for Proactive Scheduling Scan."""

    schema_version: Literal["1.0"] = "1.0"
    event_time_utc: str
    request_id: str = Field(..., min_length=1)
    trace_id: str | None = None
    callback_url: str | None = None
    dc_timezone: str = Field(default="Asia/Ho_Chi_Minh", min_length=1)
    scan_id: str = Field(..., min_length=1, max_length=128)
    lookback_days: int = Field(..., ge=1, le=90)
    horizon_days: int = Field(..., ge=1, le=30)
    search_from_utc: str
    search_to_utc: str
    policy: SchedulingDispatchPolicyV1
    graph_snapshot: SchedulingDispatchGraphSnapshotV1
    active_change_freezes: list[SchedulingDispatchFreezeV1] = Field(default_factory=list)
    existing_windows: list[SchedulingDispatchWindowV1] = Field(default_factory=list)
    recurring_alerts: list[SchedulingScanRecurringAlertV1] = Field(default_factory=list)
    upcoming_occurrences: list[SchedulingScanUpcomingOccurrenceV1] = Field(default_factory=list)

    @field_validator("event_time_utc", "search_from_utc", "search_to_utc")
    @classmethod
    def _validate_utc(cls, v: str) -> str:
        return _ensure_utc_iso(v)


class GuardrailFindingV1(SchedulingOutboundModel):
    code: GuardrailFindingCode
    severity: GuardrailSeverity
    message: str = Field(..., min_length=1)
    downstream_asset_ref: str | None = None
    conflicting_ids: list[str] = Field(default_factory=list)
    affected_asset_refs: list[str] = Field(default_factory=list)


class CandidateSlotV1(SchedulingOutboundModel):
    slot_index: int = Field(..., ge=0, le=2)
    starts_at_utc: str
    ends_at_utc: str
    score: float
    blast_radius_count: int = Field(..., ge=0)
    soft_warnings: list[GuardrailFindingV1] = Field(default_factory=list)
    batch_consolidated_ids: list[str] = Field(default_factory=list)

    @field_validator("starts_at_utc", "ends_at_utc")
    @classmethod
    def _validate_utc(cls, v: str) -> str:
        return _ensure_utc_iso(v)

    @field_validator("soft_warnings")
    @classmethod
    def _forbid_hard_blocks(cls, v: list[GuardrailFindingV1]) -> list[GuardrailFindingV1]:
        for finding in v:
            if finding.severity == GuardrailSeverity.HARD_BLOCK:
                raise ValueError(
                    f"CandidateSlotV1 must never contain HARD_BLOCK finding ({finding.code})"
                )
        return v


class ChecklistDraftItemV1(SchedulingOutboundModel):
    step_id: str | None = None
    title: str = Field(..., min_length=1, max_length=500)
    runbook_ref: str | None = Field(default=None, max_length=512)


class ProposalCitationV1(SchedulingOutboundModel):
    source_id: str = Field(..., min_length=1)
    title: str = Field(..., min_length=1)
    excerpt: str | None = None


class SchedulingProposalCallbackV1(SchedulingOutboundModel):
    """Strict producer payload matching core-backend ``proposalCallbackSchema``."""

    schema_version: Literal["1.0"] = "1.0"
    callback_mode: ProposalCallbackMode = ProposalCallbackMode.UPDATE_EXISTING
    proposal_id: str = Field(..., pattern=r"^prp-[A-Za-z0-9_-]+$", max_length=128)
    scan_id: str | None = Field(default=None, max_length=128)
    trigger_source: ProposalTriggerSource | None = None
    urgency: ProposalUrgency | None = None
    target_asset_refs: list[str] | None = None
    event_time_utc: str
    ingested_time_utc: str
    status: ProposalCallbackStatus
    synthesis_mode: SynthesisMode
    fallback_reason_code: FallbackReasonCode | None = None
    candidate_slots: list[CandidateSlotV1] = Field(default_factory=list, max_length=3)
    rationale: str | None = Field(default=None, max_length=4000)
    checklist_draft: list[ChecklistDraftItemV1] = Field(default_factory=list)
    citations: list[ProposalCitationV1] = Field(default_factory=list)
    abstain_reason: str | None = Field(default=None, max_length=2000)

    @field_validator("event_time_utc", "ingested_time_utc")
    @classmethod
    def _validate_utc(cls, v: str) -> str:
        return _ensure_utc_iso(v)

    @model_validator(mode="after")
    def _validate_invariants(self) -> SchedulingProposalCallbackV1:
        if self.status == ProposalCallbackStatus.PROPOSED and not self.candidate_slots:
            raise ValueError("PROPOSED callback requires at least one candidate_slot")
        if self.callback_mode == ProposalCallbackMode.CREATE_FROM_SCAN:
            if not self.scan_id:
                raise ValueError("scan_id is required when callback_mode is CREATE_FROM_SCAN")
            if not self.target_asset_refs:
                raise ValueError(
                    "target_asset_refs is required when callback_mode is CREATE_FROM_SCAN"
                )
        if self.synthesis_mode == SynthesisMode.DETERMINISTIC_FALLBACK:
            if self.fallback_reason_code is None:
                raise ValueError(
                    "fallback_reason_code is required when synthesis_mode is DETERMINISTIC_FALLBACK"
                )
        elif self.fallback_reason_code is not None:
            raise ValueError(
                "fallback_reason_code must be None unless synthesis_mode is DETERMINISTIC_FALLBACK"
            )
        return self


class SchedulingAcceptedResponseV1(SchedulingOutboundModel):
    schema_version: Literal["1.0"] = "1.0"
    accepted: Literal[True] = True
    proposal_id: str | None = None
    scan_id: str | None = None


class SchedulingScanSyncResponseV1(SchedulingOutboundModel):
    schema_version: Literal["1.0"] = "1.0"
    scan_id: str = Field(..., min_length=1, max_length=128)
    proposals: list[SchedulingProposalCallbackV1] = Field(default_factory=list)

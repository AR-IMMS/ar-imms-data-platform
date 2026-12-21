"""Operator feedback contract feeding drift monitoring and the knowledge flywheel (v1)."""

from __future__ import annotations

from typing import Literal

from pydantic import Field

from contracts.common.base import VersionedModel

FeedbackLabel = Literal["accurate", "false_positive", "wrong_rca", "unhelpful_checklist"]


class OperatorFeedbackV1(VersionedModel):
    """Engineer assessment of an incident investigation submitted after triage/closure."""

    incident_id: str = Field(..., min_length=1)
    investigation_id: str | None = Field(
        default=None,
        description="Optional specific AI investigation run being rated.",
    )
    label: FeedbackLabel
    confirmed_root_cause: str | None = Field(
        default=None,
        description="Engineer-confirmed root cause text when known.",
    )
    effective_steps: list[str] = Field(
        default_factory=list,
        description="Verified remediation steps that worked in practice.",
    )
    verified_by_engineer: bool = Field(
        default=False,
        description="Only True allows promotion into Qdrant incident_cases.",
    )
    asset_type: str | None = Field(
        default=None,
        description="Resolved asset type (NODE, WORKLOAD, COOLING, RACK, SERVER).",
    )
    service: str | None = Field(
        default=None,
        description="Optional affected service label matching retriever metadata filter.",
    )
    notes: str | None = None
    submitted_at: str = Field(..., min_length=1, description="ISO-8601 UTC submission timestamp.")

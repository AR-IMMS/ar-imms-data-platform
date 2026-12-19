from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class ReleaseManifest(BaseModel):
    """Immutable release manifest published by eval/promote.py to R2."""

    schema_version: str = Field(default="v1", alias="schema")
    release_id: str
    alias: Literal["production", "shadow", "canary"] = "shadow"
    feature_set_hash: str
    model_uri: str | None = None
    qdrant_runbooks_collection: str = "runbooks"
    qdrant_incidents_collection: str = "incident_cases"
    eval_metrics: dict[str, float] = Field(default_factory=dict)
    created_at: str
    ext: dict[str, Any] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}


class IncidentCase(BaseModel):
    """Verified incident record for Qdrant Knowledge Flywheel & Golden Dataset."""

    incident_id: str
    asset_type: str
    service: str | None = None
    rack_zone: str | None = None
    env: str = "prod"
    symptoms_summary: str
    confirmed_root_cause: str
    effective_steps: list[str] = Field(default_factory=list)
    resolution_time_minutes: int | None = None
    verified_by_engineer: bool = False
    infra_version: str = "v1"
    valid_to: str | None = None


class OperatorFeedback(BaseModel):
    """Engineer feedback signal for drift monitoring and offline eval."""

    incident_id: str
    label: Literal["false_positive", "wrong_rca", "unhelpful_checklist", "accurate"]
    notes: str | None = None
    submitted_at: str

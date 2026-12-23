"""Qdrant knowledge contracts for runbook chunks and verified incident cases (v1)."""

from __future__ import annotations

from pydantic import Field

from contracts.common.base import VersionedModel


class RunbookChunkV1(VersionedModel):
    """Indexed runbook section stored in Qdrant with hard pre-filter metadata."""

    doc_id: str = Field(..., min_length=1, description="Stable runbook document identifier.")
    chunk_id: str = Field(..., min_length=1, description="Deterministic chunk identifier.")
    title: str = Field(..., min_length=1, description="Runbook document title.")
    section: str = Field(..., description="Markdown heading path for this chunk.")
    asset_types: list[str] = Field(
        default_factory=list,
        description="Allowed asset types for hard metadata pre-filtering.",
    )
    services: list[str] = Field(
        default_factory=list,
        description="Allowed service names for hard metadata pre-filtering.",
    )
    env: str = Field(default="prod", description="Environment applicability tag.")
    valid_from: str | None = Field(default=None, description="ISO-8601 start of validity.")
    valid_to: str | None = Field(default=None, description="ISO-8601 expiry date if retired.")
    source_uri: str | None = Field(default=None, description="Upstream repository/file URL.")
    text: str = Field(..., min_length=1, description="Chunk markdown body text.")
    content_sha256: str = Field(..., min_length=1, description="SHA-256 hash for idempotent upsert.")


class IncidentCaseV1(VersionedModel):
    """Resolved incident record eligible for Qdrant memory and Golden Datasets.

    Invariant: ``verified_by_engineer`` MUST be ``True`` before indexing into
    the trusted Qdrant ``incident_cases`` collection.
    """

    incident_id: str = Field(..., min_length=1)
    asset_type: str = Field(..., min_length=1)
    service: str | None = None
    rack_zone: str | None = None
    env: str = "prod"
    symptoms_summary: str = Field(..., min_length=1)
    confirmed_root_cause: str = Field(..., min_length=1)
    effective_steps: list[str] = Field(default_factory=list)
    resolution_time_minutes: int | None = Field(default=None, ge=0)
    verified_by_engineer: bool = Field(
        default=False,
        description="Guard against memory poisoning; must be True to enter Qdrant.",
    )
    infra_version: str = "v1"
    valid_to: str | None = None

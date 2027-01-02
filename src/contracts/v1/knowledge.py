"""Qdrant knowledge contracts for linked runbooks, incident cases, embedders, and drift (v1)."""

from __future__ import annotations

from typing import Literal, Protocol

from pydantic import BaseModel, Field

from contracts.common.base import VersionedModel

KnowledgeDomain = Literal[
    "compute",
    "storage",
    "network",
    "database",
    "container",
    "thermal_power",
    "security",
    "deployment_change",
    "observability",
    "general",
]


class KnowledgeLinkV1(BaseModel):
    """Explicit cross-entity links connecting knowledge to operational entities."""

    asset_refs: list[str] = Field(default_factory=list)
    asset_types: list[str] = Field(default_factory=list)
    services: list[str] = Field(default_factory=list)
    metric_names: list[str] = Field(default_factory=list)
    signal_patterns: list[str] = Field(default_factory=list)
    related_runbook_ids: list[str] = Field(default_factory=list)
    related_incident_ids: list[str] = Field(default_factory=list)


class RunbookChunkV1(VersionedModel):
    """Indexed runbook section stored in Qdrant with hard pre-filter metadata."""

    doc_id: str = Field(..., min_length=1, description="Stable runbook document identifier.")
    chunk_id: str = Field(..., min_length=1, description="Deterministic chunk identifier.")
    title: str = Field(..., min_length=1, description="Runbook document title.")
    section: str = Field(..., description="Markdown heading path for this chunk.")
    domain: KnowledgeDomain = Field(default="general")
    links: KnowledgeLinkV1 = Field(default_factory=KnowledgeLinkV1)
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
    source_hash: str = Field(
        default="",
        description="SHA-256 of the entire source document for clean incremental sync.",
    )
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
    domain: KnowledgeDomain = "general"
    links: KnowledgeLinkV1 = Field(default_factory=KnowledgeLinkV1)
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


class EmbedderConfigV1(BaseModel):
    """Configuration for pluggable dense+sparse ``HybridEmbedder`` adapters."""

    provider: Literal["fastembed_local", "openai_api", "gemini_api", "local_hash"] = "fastembed_local"
    model_name: str = "BAAI/bge-small-en-v1.5"
    api_base_url: str | None = None
    api_key: str | None = None
    sparse_buckets: int = Field(default=65_536, ge=1024)
    timeout_s: float = Field(default=20.0, gt=0.0)


class SyncStatsV1(BaseModel):
    """Summary returned by clean incremental ``sync_runbooks_dir``."""

    collection: str
    docs_scanned: int = 0
    docs_updated: int = 0
    docs_skipped_unchanged: int = 0
    stale_points_deleted: int = 0
    upserted_points: int = 0


class DriftStorePort(Protocol):
    """Persistent store for AI feedback drift counters (MongoDB or in-memory)."""

    def record(
        self,
        *,
        label: str,
        verified: bool,
        indexed: bool,
        incident_id: str,
        domain: str = "general",
        event_id: str | None = None,
    ) -> None: ...

    def snapshot(self) -> dict[str, int]: ...

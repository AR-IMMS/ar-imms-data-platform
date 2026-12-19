from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class EvidenceRef(BaseModel):
    """Pointer to a verifiable telemetry query or artifact."""

    source: str = Field(..., description="prometheus | loki | tempo | duckdb | qdrant | r2")
    query_ref: str = Field(..., description="Exact PromQL/LogQL/TraceQL/SQL or artifact URI")
    window_start_ms: int | None = None
    window_end_ms: int | None = None
    sha256: str | None = None


class Envelope(BaseModel):
    """Versioned message/artifact envelope (ADR-0002 Section 5)."""

    schema_version: str = Field(default="v2", alias="schema")
    id: str
    release_id: str | None = None
    ext: dict[str, Any] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}

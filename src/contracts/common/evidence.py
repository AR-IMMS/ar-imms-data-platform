"""Verifiable evidence reference shared across snapshots, findings, and briefs."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

EvidenceSource = Literal["prometheus", "loki", "tempo", "qdrant", "r2", "snapshot", "core_api", "web"]


class EvidenceRef(BaseModel):
    """Pointer to an immutable telemetry query, snapshot artifact, or knowledge chunk.

    Every claim emitted by ``arimms_dp``, RAG retrieval, or ``IncidentBriefV1``
    must reference verifiable evidence rather than free-form citations.
    """

    source: EvidenceSource = Field(
        ...,
        description="Origin system hosting the referenced evidence.",
    )
    query_ref: str = Field(
        ...,
        min_length=1,
        description="Exact PromQL/LogQL/TraceQL query, Qdrant doc ref, or artifact URI.",
    )
    window_start_ms: int | None = Field(
        default=None,
        ge=0,
        description="Inclusive query window start timestamp in epoch milliseconds (UTC).",
    )
    window_end_ms: int | None = Field(
        default=None,
        ge=0,
        description="Exclusive query window end timestamp in epoch milliseconds (UTC).",
    )
    sha256: str | None = Field(
        default=None,
        description="Optional lowercase hex SHA-256 digest of the referenced payload/artifact.",
    )

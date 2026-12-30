"""Base versioned contract envelope shared across all AR-IMMS data contracts."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class VersionedModel(BaseModel):
    """Base model enforcing explicit schema versioning and forward-compatible extensions.

    Additive-only changes bump the minor version inside the same major package
    (e.g., ``1.0`` -> ``1.1``). Breaking changes require a new major package
    (e.g., ``contracts.v2``) plus a centralized upcaster in ``contracts.compat``.
    """

    schema_version: str = Field(
        default="1.0",
        alias="schema",
        description="Semantic major.minor contract version (e.g., '1.0').",
    )
    ext: dict[str, Any] = Field(
        default_factory=dict,
        description="Forward-compatible extension map preserved across skew.",
    )

    model_config = ConfigDict(populate_by_name=True)

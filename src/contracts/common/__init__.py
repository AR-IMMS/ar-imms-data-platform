"""Shared primitives reused across all contract major versions."""

from contracts.common.base import VersionedModel
from contracts.common.evidence import EvidenceRef, EvidenceSource

__all__ = ["EvidenceRef", "EvidenceSource", "VersionedModel"]

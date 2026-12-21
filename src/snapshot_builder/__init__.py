"""Isolated SnapshotBuilder package freezing LGTM hot-path context into IncidentSnapshotV1."""

from snapshot_builder.builder import SnapshotBuilder, compute_manifest_sha256
from snapshot_builder.horizons import (
    compute_expanded_horizon,
    compute_fixed_horizons,
    compute_t_true_start_ms,
)
from snapshot_builder.reader import SnapshotData, SnapshotReader

__all__ = [
    "SnapshotBuilder",
    "SnapshotData",
    "SnapshotReader",
    "compute_expanded_horizon",
    "compute_fixed_horizons",
    "compute_manifest_sha256",
    "compute_t_true_start_ms",
]

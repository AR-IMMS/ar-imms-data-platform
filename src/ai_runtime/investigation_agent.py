"""Block 2: Investigation Agent executing arimms_dp strictly over IncidentSnapshotV1."""

from __future__ import annotations

from arimms_dp.pipeline import run_arimms_dp
from contracts.v1 import EvidenceBundleV1, IncidentSnapshotV1, SnapshotDataV1


def gather_evidence_from_snapshot(
    snapshot: IncidentSnapshotV1,
    data: SnapshotDataV1,
) -> EvidenceBundleV1:
    """Run the shared 6-block ``arimms_dp`` engine on an immutable snapshot."""
    return run_arimms_dp(
        snapshot,
        metrics_meso=data.metrics_meso,
        metrics_macro_baseline=data.metrics_macro_baseline,
        logs_micro=data.logs_micro,
        traces_micro=data.traces_micro,
        change_events_meso=data.change_events_meso,
    )

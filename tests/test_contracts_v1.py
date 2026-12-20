"""Contract invariant tests for AR-IMMS versioned contracts/v1 package."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from contracts.common import EvidenceRef
from contracts.compat import export_v1_json_schemas, parse_versioned
from contracts.v1 import (
    AssetGraphEdgeV1,
    AssetGraphNodeV1,
    AssetGraphSnapshotV1,
    EvidenceRequestV1,
    HorizonWindowV1,
    IncidentBriefV1,
    IncidentCaseV1,
    IncidentSnapshotV1,
    OperatorFeedbackV1,
    SnapshotArtifactURIsV1,
    SnapshotHorizonsV1,
)


def _sample_snapshot() -> IncidentSnapshotV1:
    return IncidentSnapshotV1(
        snapshot_id="snap-inc-1-v1",
        snapshot_version=1,
        incident_id="inc-1",
        t_true_start_ms=1_700_000_000_000,
        buffer_seconds=120,
        horizons=SnapshotHorizonsV1(
            micro=HorizonWindowV1(start_ms=1_699_999_700_000, end_ms=1_700_000_300_000),
            meso=HorizonWindowV1(start_ms=1_699_996_400_000, end_ms=1_700_000_000_000, step_s=15),
            macro=HorizonWindowV1(start_ms=1_699_910_000_000, end_ms=1_699_913_600_000, step_s=15),
        ),
        asset_graph=AssetGraphSnapshotV1(
            graph_version="agv1",
            generated_at="2026-12-20T00:00:00Z",
            nodes=[
                AssetGraphNodeV1(
                    ref="asset:srv-01",
                    kind="asset",
                    id="srv-01",
                    name="Server 01",
                    asset_type="SERVER",
                    labels={"node_id": "node-01"},
                ),
                AssetGraphNodeV1(
                    ref="asset:crac-01",
                    kind="asset",
                    id="crac-01",
                    name="CRAC 01",
                    asset_type="COOLING",
                ),
            ],
            edges=[
                AssetGraphEdgeV1(
                    id="e1",
                    kind="cooled_by",
                    src_ref="asset:srv-01",
                    dst_ref="asset:crac-01",
                )
            ],
        ),
        artifacts=SnapshotArtifactURIsV1(
            metrics_meso_uri="s3://ar-imms/snapshots/v1/inc-1/v1/metrics_meso.parquet",
            logs_micro_uri="s3://ar-imms/snapshots/v1/inc-1/v1/logs_micro.parquet",
        ),
        source_queries=[
            EvidenceRef(
                source="prometheus",
                query_ref='rate(node_cpu_seconds_total{node_id="node-01"}[2m])',
                window_start_ms=1_699_996_400_000,
                window_end_ms=1_700_000_000_000,
            )
        ],
        missing_sources=["traces"],
        sha256="a" * 64,
    )


def test_asset_graph_rejects_pdu_and_powered_by() -> None:
    with pytest.raises(ValidationError, match="PDU"):
        AssetGraphNodeV1(
            ref="asset:pdu-01",
            kind="asset",
            id="pdu-01",
            name="PDU 01",
            asset_type="pdu",
        )

    with pytest.raises(ValidationError):
        AssetGraphEdgeV1(
            id="e-bad",
            kind="powered_by",  # type: ignore[arg-type]
            src_ref="asset:srv-01",
            dst_ref="asset:pdu-01",
        )


def test_horizon_window_bounds_validated() -> None:
    with pytest.raises(ValidationError, match="end_ms"):
        HorizonWindowV1(start_ms=2000, end_ms=1000)


def test_evidence_request_caps_round_and_horizons() -> None:
    req = EvidenceRequestV1(
        incident_id="inc-1",
        base_snapshot_id="snap-inc-1-v1",
        missing_sources=["metrics"],
        requested_horizon="6h",
        reason="Slow-burn trend predates 60m window.",
    )
    assert req.round == 2

    with pytest.raises(ValidationError):
        EvidenceRequestV1(
            incident_id="inc-1",
            base_snapshot_id="snap-inc-1-v1",
            round=3,  # type: ignore[arg-type]
            missing_sources=["metrics"],
            requested_horizon="6h",
            reason="Should fail round cap.",
        )

    with pytest.raises(ValidationError):
        EvidenceRequestV1(
            incident_id="inc-1",
            base_snapshot_id="snap-inc-1-v1",
            missing_sources=["metrics"],
            requested_horizon="72h",  # type: ignore[arg-type]
            reason="Should fail horizon whitelist.",
        )


def test_incident_brief_enforces_three_status_values() -> None:
    brief = IncidentBriefV1(
        incident_id="inc-1",
        snapshot_id="snap-inc-1-v1",
        status="degraded",
        summary="Deterministic RCA fallback without LLM.",
        evidence_refs=[
            EvidenceRef(
                source="snapshot",
                query_ref="s3://ar-imms/snapshots/v1/inc-1/v1/manifest.json",
            )
        ],
    )
    assert brief.status == "degraded"

    with pytest.raises(ValidationError):
        IncidentBriefV1(
            incident_id="inc-1",
            snapshot_id="snap-inc-1-v1",
            status="completed",  # type: ignore[arg-type]
            summary="Legacy status must be rejected.",
        )


def test_snapshot_uses_artifact_uris_and_roundtrips_via_compat_registry() -> None:
    snap = _sample_snapshot()
    raw = snap.model_dump(by_alias=True)
    assert raw["schema"] == "1.0"
    assert "metrics_meso_uri" in raw["artifacts"]
    assert "metrics_meso" not in raw

    parsed = parse_versioned("incident_snapshot", raw)
    assert isinstance(parsed, IncidentSnapshotV1)
    assert parsed.snapshot_id == "snap-inc-1-v1"

    bad_version = dict(raw, schema="2.0")
    with pytest.raises(ValueError, match="Unsupported major"):
        parse_versioned("incident_snapshot", bad_version)


def test_incident_case_and_feedback_preserve_verification_guard() -> None:
    case = IncidentCaseV1(
        incident_id="inc-1",
        asset_type="SERVER",
        symptoms_summary="CPU saturated",
        confirmed_root_cause="Runaway worker process",
    )
    assert case.verified_by_engineer is False

    fb = OperatorFeedbackV1(
        incident_id="inc-1",
        label="accurate",
        confirmed_root_cause="Runaway worker process",
        verified_by_engineer=True,
        submitted_at="2026-12-20T12:00:00Z",
    )
    assert fb.verified_by_engineer is True


def test_export_v1_json_schemas(tmp_path: Path) -> None:
    written = export_v1_json_schemas(tmp_path)
    assert len(written) == 4
    names = {p.name for p in written}
    assert names == {
        "incident-snapshot.schema.json",
        "evidence-request.schema.json",
        "incident-brief.schema.json",
        "operator-feedback.schema.json",
    }
    for path in written:
        data = json.loads(path.read_text(encoding="utf-8"))
        assert data["$schema"] == "https://json-schema.org/draft/2020-12/schema"
        assert "properties" in data

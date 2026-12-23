"""Tests verifying strict causality and Online/Offline parity of promoted EWMA slope feature."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np

from ai_runtime.brief_builder import build_incident_brief
from arimms_dp.metrics.features.transforms import causal_ewma_slope
from arimms_dp.metrics.snapshot_scorer import (
    SNAPSHOT_FEATURE_SPEC,
    compute_feature_set_hash,
    score_snapshot_metrics,
)
from arimms_dp.pipeline import run_arimms_dp
from contracts.v1 import (
    AssetGraphNodeV1,
    AssetGraphSnapshotV1,
    HorizonWindowV1,
    IncidentSnapshotV1,
    InvestigationRequestV1,
    KnowledgeAnswerV1,
    SnapshotArtifactURIsV1,
    SnapshotHorizonsV1,
)


def test_causal_ewma_slope_ignores_future_perturbations():
    base = np.array([22.0, 22.1, 21.9, 22.0, 22.2, 22.5, 22.9, 23.4, 24.0, 24.7])
    perturbed = base.copy()
    perturbed[6:] = 999.0  # Extreme future spike must not leak backward.

    out_base = causal_ewma_slope(base, alpha=0.3, window_steps=4)
    out_pert = causal_ewma_slope(perturbed, alpha=0.3, window_steps=4)

    assert np.allclose(out_base[:6], out_pert[:6], equal_nan=True)
    assert out_base[9] > 0.2
    assert out_pert[9] > out_base[9]


def test_feature_set_hash_is_deterministic_and_propagates_to_brief():
    h1 = compute_feature_set_hash()
    h2 = compute_feature_set_hash(dict(SNAPSHOT_FEATURE_SPEC))
    assert h1 == h2
    assert len(h1) == 16

    changed = dict(SNAPSHOT_FEATURE_SPEC, z_threshold=4.0)
    assert compute_feature_set_hash(changed) != h1

    base_ts = 1_766_000_000_000
    macro = [
        {
            "ts_ms": base_ts - 86_400_000 + i * 15_000,
            "asset_ref": "asset:crac-01",
            "metric_name": "inlet_temp_c",
            "value": 22.0 + (0.05 if i % 2 == 0 else -0.05),
        }
        for i in range(16)
    ]
    # Slow thermal drift that reaches z ~ 3.0 with steady EWMA slope.
    meso = [
        {
            "ts_ms": base_ts + i * 15_000,
            "asset_ref": "asset:crac-01",
            "metric_name": "inlet_temp_c",
            "value": 22.0 + max(0, i - 6) * 0.05,
        }
        for i in range(16)
    ]

    findings, notes = score_snapshot_metrics(meso, macro, snapshot_id="snap-ewma-1")
    assert notes == []
    assert len(findings) == 1
    assert "slope=" in findings[0].deviation

    snapshot = IncidentSnapshotV1(
        snapshot_id="snap-ewma-1",
        incident_id="inc-ewma-1",
        t_true_start_ms=base_ts,
        horizons=SnapshotHorizonsV1(
            micro=HorizonWindowV1(start_ms=base_ts, end_ms=base_ts + 300_000),
            meso=HorizonWindowV1(start_ms=base_ts, end_ms=base_ts + 300_000),
            macro=HorizonWindowV1(
                start_ms=base_ts - 86_400_000, end_ms=base_ts - 86_100_000
            ),
        ),
        asset_graph=AssetGraphSnapshotV1(
            graph_version="g-1",
            generated_at="2026-12-21T02:00:00Z",
            nodes=[
                AssetGraphNodeV1(
                    ref="asset:crac-01",
                    kind="asset",
                    id="crac-01",
                    name="CRAC-01",
                    asset_type="COOLING",
                )
            ],
            edges=[],
        ),
        artifacts=SnapshotArtifactURIsV1(),
        sha256="abc123",
    )
    bundle = run_arimms_dp(
        snapshot,
        metrics_meso=meso,
        metrics_macro_baseline=macro,
        logs_micro=[],
        traces_micro=[],
        change_events_meso=[],
    )
    assert bundle.ext["feature_set_hash"] == h1

    brief = build_incident_brief(
        InvestigationRequestV1(incident_id="inc-ewma-1", title="Thermal drift"),
        bundle,
        KnowledgeAnswerV1(abstained=True),
        snapshot=snapshot,
    )
    assert brief.ext["feature_set_hash"] == h1


def test_notebook_is_valid_json():
    nb_path = Path(__file__).resolve().parents[1] / "notebooks" / "01_thermal_burst_feature_exploration.ipynb"
    data = json.loads(nb_path.read_text(encoding="utf-8"))
    assert data["nbformat"] == 4
    assert len(data["cells"]) >= 2

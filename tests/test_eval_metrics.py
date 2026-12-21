from __future__ import annotations

import numpy as np
import pytest

from eval.harness.ad_metrics import (
    compute_detection_delay_s,
    compute_event_metrics,
    compute_false_alarms_per_hour,
    compute_point_adjusted_f1,
    compute_point_metrics,
)
from eval.harness.rca_metrics import RCACase, compute_rca_metrics
from arimms_dp.rca import create_ranker


def test_ad_metrics_hand_computed() -> None:
    y_true = np.array([0, 0, 1, 1, 1, 1, 0, 0], dtype=np.int8)
    y_pred = np.array([0, 1, 0, 1, 1, 0, 0, 0], dtype=np.int8)
    ts_ms = np.arange(8, dtype=np.int64) * 15_000

    pt = compute_point_metrics(y_true, y_pred)
    assert pt["tp"] == 2 and pt["fp"] == 1 and pt["fn"] == 2
    assert pt["precision"] == pytest.approx(2.0 / 3.0)
    assert pt["recall"] == pytest.approx(0.5)
    assert pt["f1"] == pytest.approx(4.0 / 7.0)

    ev = compute_event_metrics([(y_true, y_pred)])
    assert ev["total_events"] == 1
    assert ev["detected_events"] == 1
    assert ev["fp_events"] == 1
    assert ev["event_precision"] == pytest.approx(0.5)
    assert ev["event_recall"] == pytest.approx(1.0)
    assert ev["event_f1"] == pytest.approx(2.0 / 3.0)

    pa = compute_point_adjusted_f1([(y_true, y_pred)])
    assert pa["optimistic_warning"] is True
    # Adjusted pred has TP=4, FP=1, FN=0 -> P=4/5, R=1 -> F1=8/9
    assert pa["point_adjusted_f1"] == pytest.approx(8.0 / 9.0)

    # First true pos at ts=30_000, first alarm inside window at ts=45_000 -> delay = 15.0s
    assert compute_detection_delay_s(ts_ms, y_true, y_pred) == pytest.approx(15.0)

    # 4 normal points * 15s = 60s = 1/60 hour; 1 FP -> 60.0 FA/hr
    assert compute_false_alarms_per_hour(y_true, y_pred, step_ms=15_000) == pytest.approx(60.0)


def test_rca_metrics_and_pagerank_propagation() -> None:
    cases = [
        RCACase("e1", ["a", "b", "c"], "a", {"b"}),
        RCACase("e2", ["x", "a", "b"], "a", {"b"}),
    ]
    res = compute_rca_metrics(cases, k_values=(1, 3))
    assert res["ac_at_k"]["1"] == pytest.approx(0.5)
    assert res["ac_at_k"]["3"] == pytest.approx(1.0)
    assert res["mrr"] == pytest.approx(0.75)
    # e1 P@3 = |{a,b}|/3 = 2/3; e2 P@3 = |{a,b}|/3 = 2/3
    assert res["precision_at_k"]["3"] == pytest.approx(2.0 / 3.0)
    assert res["avg_at_k"]["3"] == pytest.approx((0.5 + 1.0 + 1.0) / 3.0)

    # PageRank must propagate symptom on caller (edge-gateway) toward callee (edge-worker)
    ranker = create_ranker("topology_pagerank")
    scores = {
        "container:ubuntu-vm:edge-worker": [(15_000, 4.0)],
        "container:ubuntu-vm:edge-gateway": [(15_000, 4.2)],
        "host:ubuntu-vm": [(15_000, 0.5)],
    }
    edges = [
        {"src_entity_id": "service:edge-gateway", "dst_entity_id": "service:edge-worker", "kind": "calls", "weight": 10.0},
        {"src_entity_id": "container:ubuntu-vm:edge-worker", "dst_entity_id": "host:ubuntu-vm", "kind": "runs_on", "weight": 1.0},
        {"src_entity_id": "container:ubuntu-vm:edge-gateway", "dst_entity_id": "host:ubuntu-vm", "kind": "runs_on", "weight": 1.0},
    ]
    ranked = ranker.rank(scores, edges, onset_ts_ms=15_000)
    assert ranked[0][0] == "container:ubuntu-vm:edge-worker"


def test_pagerank_eliminates_leaf_sink_bias_and_late_victim_hijack() -> None:
    ranker = create_ranker("topology_pagerank")

    # Case 1: Caller fails while leaf dependency stays healthy -> caller MUST stay #1.
    scores_healthy_leaf = {
        "workload:carts": [(10_000, 4.5)],
    }
    edges_ss = [
        {"src_entity_id": "workload:carts", "dst_entity_id": "workload:carts-db", "kind": "depends_on", "weight": 1.0},
        {"src_entity_id": "workload:carts", "dst_entity_id": "asset:srv-ss-01", "kind": "runs_on", "weight": 1.0},
        {"src_entity_id": "workload:carts-db", "dst_entity_id": "asset:srv-ss-01", "kind": "runs_on", "weight": 1.0},
    ]
    ranked_1 = ranker.rank(scores_healthy_leaf, edges_ss, onset_ts_ms=10_000, include_uninstrumented=True)
    assert ranked_1[0][0] == "workload:carts"

    # Case 2: Early strong caller beats late weak downstream leaf.
    scores_late_victim = {
        "workload:checkoutservice": [(10_000, 4.8)],
        "workload:productcatalogservice": [(190_000, 2.4)],
    }
    edges_ob = [
        {"src_entity_id": "workload:checkoutservice", "dst_entity_id": "workload:productcatalogservice", "kind": "depends_on", "weight": 1.0},
        {"src_entity_id": "rack:r1", "dst_entity_id": "asset:srv-1", "kind": "contains", "weight": 1.0},
        {"src_entity_id": "rack:r1", "dst_entity_id": "asset:srv-2", "kind": "contains", "weight": 1.0},
        {"src_entity_id": "workload:checkoutservice", "dst_entity_id": "asset:srv-1", "kind": "runs_on", "weight": 1.0},
        {"src_entity_id": "workload:productcatalogservice", "dst_entity_id": "asset:srv-2", "kind": "runs_on", "weight": 1.0},
    ]
    ranked_2 = ranker.rank(scores_late_victim, edges_ob, onset_ts_ms=10_000, include_uninstrumented=True)
    assert ranked_2[0][0] == "workload:checkoutservice"
    assert ranked_2[0][0] != "rack:r1"

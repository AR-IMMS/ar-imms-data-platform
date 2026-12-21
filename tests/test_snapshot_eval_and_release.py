"""Offline tests for unified snapshot eval harness, offline MLflow, and ReleaseManifestV1."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from qdrant_client import QdrantClient

from eval.datasets.adapters import (
    load_loghub_subset,
    load_rcaeval_subset,
    load_smd_subset,
)
from eval.harness.snapshot_eval import ReleaseGatePolicy, evaluate_golden_snapshots
from eval.mlflow_tracker import log_eval_run
from eval.promote import (
    build_release_manifest,
    promote_release,
    publish_release_manifest,
    resolve_release,
    rollback_release,
)
from knowledge.indexer import KnowledgeIndexer
from knowledge.retriever import KnowledgeRetriever
from storage.store import LocalFSStore


class _FakeLLM:
    def synthesize(self, req, evidence, knowledge):
        refs = [f.evidence.query_ref for f in evidence.findings if f.evidence is not None]
        return {
            "summary": f"Synthesized brief for {req.incident_id}",
            "checklist": ["Inspect primary component", "Verify recovery metrics"],
            "worklog_draft": f"Investigated {req.incident_id}",
            "evidence_query_refs": refs,
        }


def test_unified_snapshot_eval_passes_gate_and_logs_offline_mlflow(tmp_path: Path):
    store = LocalFSStore(tmp_path / "data")
    enrichment = Path(__file__).resolve().parents[1] / "configs" / "topology_enrichment.yaml"
    runbooks_dir = Path(__file__).resolve().parents[1] / "definitions" / "runbooks"

    qclient = QdrantClient(location=":memory:")
    indexer = KnowledgeIndexer(client=qclient)
    indexer.index_runbooks_dir(runbooks_dir)
    retriever = KnowledgeRetriever(client=qclient)

    cases = [
        *load_rcaeval_subset(store, enrichment_path=enrichment),
        *load_smd_subset(store, enrichment_path=enrichment),
        *load_loghub_subset(store, enrichment_path=enrichment),
    ]

    report = evaluate_golden_snapshots(
        store,
        cases,
        retriever=retriever,
        llm=_FakeLLM(),
        release_id="rel-test-v1",
        gate=ReleaseGatePolicy(
            min_event_f1=0.80,
            max_normal_false_alarm_rate=0.0,
            min_rca_top1=0.50,
            min_rca_top3=0.75,
            min_citation_groundedness=1.0,
            min_abstain_accuracy=1.0,
            min_degraded_fallback_rate=1.0,
        ),
    )

    assert report["cases_evaluated"] == 6
    assert report["gate_passed"] is True, report["gate_failures"]
    assert report["metrics"]["normal_false_alarm_rate"] == 0.0
    assert report["metrics"]["degraded_fallback_rate"] == 1.0
    assert report["metrics"]["citation_groundedness"] == 1.0
    assert report["metrics"]["abstain_accuracy"] == 1.0

    report_file = tmp_path / "eval_report.json"
    report_file.write_text(json.dumps(report, indent=2), encoding="utf-8")

    # Log to local SQLite MLflow tracking URI (strictly offline, MLflow 3.x default).
    mlruns_uri = f"sqlite:///{(tmp_path / 'mlflow.db').as_posix()}"
    run_id = log_eval_run(
        "arimms-test-eval",
        params={"feature_set_hash": report["feature_set_hash"], "release_id": "rel-test-v1"},
        metrics=report["metrics"],
        tracking_uri=mlruns_uri,
        artifact_path=report_file,
        run_name="rel-test-v1",
    )
    assert run_id


def test_release_manifest_immutability_promotion_and_rollback(tmp_path: Path):
    store = LocalFSStore(tmp_path / "releases")

    m1 = build_release_manifest(
        release_id="rel-2026-01",
        feature_set_hash="hash-aaa",
        eval_metrics={"event_f1": 0.91},
        alias="shadow",
        qdrant_snapshot_id="qsnap-1",
    )
    m2 = build_release_manifest(
        release_id="rel-2026-02",
        feature_set_hash="hash-bbb",
        eval_metrics={"event_f1": 0.95},
        alias="production",
        qdrant_snapshot_id="qsnap-2",
    )

    promote_release(store, m1, target_alias="production")
    assert resolve_release(store, "production").release_id == "rel-2026-01"

    # Overwriting same release_id with different metrics is forbidden.
    tampered = m1.model_copy(update={"eval_metrics": {"event_f1": 0.12}})
    with pytest.raises(ValueError, match="immutable"):
        publish_release_manifest(store, tampered)

    # Promote v2 then roll back instantly to v1.
    promote_release(store, m2, target_alias="production")
    assert resolve_release(store, "production").release_id == "rel-2026-02"

    rollback_release(store, "production", "rel-2026-01")
    active = resolve_release(store, "production")
    assert active.release_id == "rel-2026-01"
    assert active.feature_set_hash == "hash-aaa"

    with pytest.raises(FileNotFoundError):
        rollback_release(store, "production", "rel-missing")


def test_snapshot_eval_without_rag_or_llm_reports_citation_groundedness_none(tmp_path: Path):
    store = LocalFSStore(tmp_path / "data")
    enrichment = Path(__file__).resolve().parents[1] / "configs" / "topology_enrichment.yaml"
    cases = [
        *load_rcaeval_subset(store, enrichment_path=enrichment),
        *load_smd_subset(store, enrichment_path=enrichment),
    ]
    report = evaluate_golden_snapshots(
        store,
        cases,
        retriever=None,
        llm=None,
        release_id="rel-no-rag-llm",
    )
    assert report["metrics"]["manifest_integrity_rate"] == 1.0
    assert report["metrics"]["citation_groundedness"] is None

    mlruns_uri = f"sqlite:///{(tmp_path / 'mlflow-none.db').as_posix()}"
    run_id = log_eval_run(
        "arimms-test-eval-none",
        params={"feature_set_hash": report["feature_set_hash"]},
        metrics=report["metrics"],
        tracking_uri=mlruns_uri,
        run_name="rel-no-rag-llm",
    )
    assert run_id

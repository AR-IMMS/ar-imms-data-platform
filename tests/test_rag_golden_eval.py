"""Tests validating synthetic runbooks, verified incident cases, and 28-case golden RAG eval."""

from __future__ import annotations

import json
from pathlib import Path

from qdrant_client import QdrantClient

from contracts.v1 import IncidentCaseV1
from eval.golden import evaluate_golden_set
from knowledge.chunker import parse_runbook_markdown
from knowledge.indexer import KnowledgeIndexer

REPO_ROOT = Path(__file__).resolve().parents[1]
RUNBOOKS_DIR = REPO_ROOT / "definitions" / "runbooks"
SYNTHETIC_CASES_PATH = REPO_ROOT / "definitions" / "eval" / "synthetic_incident_cases_v1.json"
GOLDEN_PATH = REPO_ROOT / "definitions" / "eval" / "golden_rag_chat_v1.json"


def test_runbooks_parse_and_sync_cleanly() -> None:
    md_files = sorted(RUNBOOKS_DIR.glob("*.md"))
    assert len(md_files) >= 18
    for path in md_files:
        chunks = parse_runbook_markdown(path)
        assert chunks, f"No chunks parsed from {path.name}"
        assert all(c.source_hash for c in chunks)
        assert all(c.doc_id for c in chunks)

    client = QdrantClient(":memory:")
    indexer = KnowledgeIndexer(client=client)
    first = indexer.sync_runbooks_dir(RUNBOOKS_DIR, collection="runbooks")
    assert first.docs_scanned == len(md_files)
    assert first.docs_updated == len(md_files)
    assert first.upserted_points > len(md_files)

    second = indexer.sync_runbooks_dir(RUNBOOKS_DIR, collection="runbooks")
    assert second.docs_skipped_unchanged == len(md_files)
    assert second.docs_updated == 0
    assert second.stale_points_deleted == 0


def test_synthetic_cases_are_valid_and_verified() -> None:
    raw_cases = json.loads(SYNTHETIC_CASES_PATH.read_text(encoding="utf-8"))
    assert len(raw_cases) == 25
    domains = set()
    for raw in raw_cases:
        case = IncidentCaseV1.model_validate(raw)
        assert case.verified_by_engineer is True
        assert case.effective_steps
        domains.add(case.domain)
    assert {
        "compute",
        "storage",
        "network",
        "database",
        "container",
        "thermal_power",
        "security",
        "deployment_change",
        "observability",
    }.issubset(domains)


def test_golden_rag_and_intent_thresholds() -> None:
    result = evaluate_golden_set(
        runbooks_dir=RUNBOOKS_DIR,
        synthetic_cases_path=SYNTHETIC_CASES_PATH,
        golden_path=GOLDEN_PATH,
    )
    assert result.total_cases == 28
    assert result.abstain_cases == 4
    assert result.recall_at_3 >= 0.80, f"Low recall@3: {result.to_dict()}"
    assert result.recall_at_5 >= 0.85, f"Low recall@5: {result.to_dict()}"
    assert result.intent_accuracy >= 0.90, f"Low intent accuracy: {result.to_dict()}"
    assert result.abstain_precision >= 0.80, f"Low abstain precision: {result.to_dict()}"
    assert result.abstain_recall >= 0.75, f"Low abstain recall: {result.to_dict()}"


def test_hard_golden_set_and_distractors_schema() -> None:
    from collections import Counter

    from eval.golden.rag_chat_benchmark import (
        render_benchmark_markdown,
        run_offline_benchmark,
    )

    hard_path = REPO_ROOT / "definitions" / "eval" / "golden_rag_chat_hard_v1.json"
    dist_path = REPO_ROOT / "definitions" / "eval" / "distractor_cases_v1.json"

    hard_items = json.loads(hard_path.read_text(encoding="utf-8"))
    dist_items = json.loads(dist_path.read_text(encoding="utf-8"))
    assert len(hard_items) == 72
    assert len(dist_items) == 10

    known_ids: set[str] = set()
    for md in RUNBOOKS_DIR.glob("*.md"):
        for line in md.read_text(encoding="utf-8").splitlines()[:20]:
            if line.startswith("doc_id:"):
                known_ids.add(line.split(":", 1)[1].strip())
                break
    for raw in json.loads(SYNTHETIC_CASES_PATH.read_text(encoding="utf-8")):
        known_ids.add(f"case:{raw['incident_id']}")

    dist_ids = set()
    for raw in dist_items:
        case = IncidentCaseV1.model_validate(raw)
        assert case.verified_by_engineer is True
        assert case.incident_id not in dist_ids
        dist_ids.add(case.incident_id)

    valid_intents = {
        "runbook_guidance",
        "incident_investigation",
        "incident_history",
        "metric_health_check",
        "topology_impact",
        "general_qa",
    }
    cats = Counter()
    for item in hard_items:
        cats[item["category"]] += 1
        assert item["expected_intent"] in valid_intents
        for doc_id in item["expected_doc_ids"]:
            assert doc_id in known_ids, f"Unknown doc_id {doc_id} in {item['id']}"

    assert cats == {
        "hard_abstain": 10,
        "write_refusal": 6,
        "raw_log_mixed": 20,
        "multi_cause": 16,
        "standard_dc": 20,
    }

    report = run_offline_benchmark(
        suite="hard",
        runbooks_dir=RUNBOOKS_DIR,
        synthetic_cases_path=SYNTHETIC_CASES_PATH,
        golden_path=hard_path,
        distractor_cases_path=dist_path,
    )
    assert report["total_cases"] == 72
    md = render_benchmark_markdown(report)
    assert "# RAG & Chat Benchmark Report" in md
    assert "recall_at_3" in md


def test_flywheel_export_only_exports_verified_cases(tmp_path: Path) -> None:
    from eval.golden.flywheel_export import export_verified_cases

    client = QdrantClient(":memory:")
    indexer = KnowledgeIndexer(client=client)
    case = IncidentCaseV1(
        incident_id="inc-exp-1",
        asset_type="NODE",
        domain="thermal_power",
        symptoms_summary="Rack A-04 CRAC inlet temp 36C",
        confirmed_root_cause="Clogged dust filter and failed fan",
        effective_steps=["Clean dust filter", "Replace chassis fan"],
        verified_by_engineer=True,
    )
    indexer.index_incident_case(case, collection="incident_cases")

    summary = export_verified_cases(client=client, collection="incident_cases", out_dir=tmp_path)
    assert summary["exported_cases"] == 1
    assert summary["candidates_written"] == 1
    exported = json.loads((tmp_path / "verified_incident_cases.json").read_text(encoding="utf-8"))
    assert exported[0]["incident_id"] == "inc-exp-1"
    assert exported[0]["domain"] == "thermal_power"
    cands = json.loads((tmp_path / "golden_candidates.json").read_text(encoding="utf-8"))
    assert cands[0]["expected_doc_ids"] == ["case:inc-exp-1"]
    assert cands[0]["needs_human_review"] is True

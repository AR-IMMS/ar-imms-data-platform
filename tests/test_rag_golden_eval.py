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

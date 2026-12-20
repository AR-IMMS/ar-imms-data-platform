"""Tests for Qdrant hybrid indexer, hard metadata pre-filter, expiry, flywheel, and abstain guard."""

from __future__ import annotations

from pathlib import Path

import pytest
from qdrant_client import QdrantClient

from contracts.v1 import IncidentCaseV1, RunbookChunkV1
from knowledge.flywheel import promote_verified_incident
from knowledge.indexer import KnowledgeIndexer
from knowledge.retriever import KnowledgeRetriever

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_index_runbooks_hard_filter_and_abstain() -> None:
    client = QdrantClient(":memory:")
    indexer = KnowledgeIndexer(client=client)
    stats = indexer.index_runbooks_dir(REPO_ROOT / "definitions" / "runbooks", collection="runbooks")
    assert stats.collection == "runbooks"
    assert stats.upserted >= 24  # 8 runbooks x 4 sections

    retriever = KnowledgeRetriever(client=client)

    # Hard metadata filter: asset_type=COOLING must return cooling runbook, never OOM.
    cooling = retriever.answer(
        "thermal temperature fan rpm crac rack overheating",
        asset_type="COOLING",
    )
    assert cooling.abstained is False
    assert any(c["doc_id"] == "rb-rack-cooling-thermal" for c in cooling.citations)
    assert all(c["doc_id"] != "rb-container-oom-killed" for c in cooling.citations)
    assert len(cooling.action_checklist) > 0

    # Exotic unknown fault must abstain rather than fabricate checklist steps.
    unknown = retriever.answer(
        "quantum flux capacitor resonance misalignment hyperspace",
        asset_type="WORKLOAD",
    )
    assert unknown.abstained is True
    assert unknown.action_checklist == []
    assert unknown.abstain_reason is not None


def test_expired_runbook_chunks_are_excluded() -> None:
    client = QdrantClient(":memory:")
    indexer = KnowledgeIndexer(client=client)
    indexer.index_runbook_chunks(
        [
            RunbookChunkV1(
                doc_id="rb-retired",
                chunk_id="rb-retired:1",
                title="Retired Legacy Database Tuning",
                section="Safe Remediation Checklist",
                asset_types=["SERVER"],
                env="prod",
                valid_to="2025-01-01T00:00:00Z",
                text="- Restart legacy daemon immediately",
                content_sha256="a" * 64,
            )
        ],
        collection="runbooks",
    )
    retriever = KnowledgeRetriever(client=client)
    hits = retriever.search(
        "legacy database tuning restart daemon",
        collection="runbooks",
        asset_type="SERVER",
        as_of_iso="2026-12-20T00:00:00Z",
    )
    assert hits == []


def test_flywheel_rejects_unverified_and_indexes_verified_case() -> None:
    client = QdrantClient(":memory:")
    indexer = KnowledgeIndexer(client=client)

    unverified = IncidentCaseV1(
        incident_id="inc-unv",
        asset_type="WORKLOAD",
        service="edge-worker",
        symptoms_summary="exit code 137 memory spike",
        confirmed_root_cause="unverified guess",
        effective_steps=["do something risky"],
        verified_by_engineer=False,
    )
    with pytest.raises(ValueError, match="unverified"):
        promote_verified_incident(indexer, unverified)

    verified = unverified.model_copy(
        update={
            "incident_id": "inc-ver-1",
            "confirmed_root_cause": "Unbounded batch cache caused cgroup OOMKill",
            "effective_steps": ["Cap batch cache size to 256MB and restart worker"],
            "verified_by_engineer": True,
        }
    )
    stats = promote_verified_incident(indexer, verified)
    assert stats.upserted == 1

    retriever = KnowledgeRetriever(client=client)
    ans = retriever.answer(
        "exit code 137 memory spike oomkill cache",
        asset_type="WORKLOAD",
        service="edge-worker",
    )
    assert ans.abstained is False
    assert any(c["doc_id"] == "case:inc-ver-1" for c in ans.citations)
    assert any("256MB" in step for step in ans.action_checklist)

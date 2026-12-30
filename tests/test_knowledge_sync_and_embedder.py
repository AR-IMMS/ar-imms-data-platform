"""Tests for linked runbooks, pluggable embedders, clean Qdrant sync, and drift store."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from qdrant_client import QdrantClient

from contracts.v1 import EmbedderConfigV1
from knowledge import embedder as emb_mod
from knowledge.embedder import (
    GeminiEmbedderProvider,
    LocalHybridEmbedder,
    OpenAIEmbedderProvider,
    create_embedder,
)
from knowledge.feedback_consumer import (
    FeedbackFlywheelConsumer,
    InMemoryDriftStore,
    render_prometheus_drift_metrics,
)
from knowledge.indexer import KnowledgeIndexer
from knowledge.retriever import KnowledgeRetriever


class _FakeResp:
    def __init__(self, payload: dict[str, Any]) -> None:
        self._bytes = json.dumps(payload).encode("utf-8")

    def read(self) -> bytes:
        return self._bytes

    def __enter__(self) -> _FakeResp:
        return self

    def __exit__(self, *args: object) -> bool:
        return False


def test_sync_runbooks_skips_unchanged_cleans_stale_and_orphans(tmp_path: Path) -> None:
    rb_dir = tmp_path / "runbooks"
    rb_dir.mkdir()
    rb1 = rb_dir / "rb-a.md"
    rb2 = rb_dir / "rb-b.md"

    rb1.write_text(
        "---\ndoc_id: rb-a\ntitle: Disk Full\ndomain: storage\nasset_types: [NODE]\nmetric_names: [host.filesystem.utilization]\n---\n\n## Detection\n- Disk over 90%\n\n## Remediation\n- Clean logs\n",
        encoding="utf-8",
    )
    rb2.write_text(
        "---\ndoc_id: rb-b\ntitle: DNS Timeout\ndomain: network\nasset_types: [NODE]\n---\n\n## Detection\n- DNS timeout spikes\n",
        encoding="utf-8",
    )

    client = QdrantClient(":memory:")
    indexer = KnowledgeIndexer(client=client)

    s1 = indexer.sync_runbooks_dir(rb_dir, collection="runbooks")
    assert s1.docs_scanned == 2 and s1.docs_updated == 2 and s1.upserted_points == 3

    # Re-sync unchanged -> skipped.
    s2 = indexer.sync_runbooks_dir(rb_dir, collection="runbooks")
    assert s2.docs_skipped_unchanged == 2 and s2.docs_updated == 0 and s2.stale_points_deleted == 0

    # Modify rb-a to have only 1 section -> stale chunk deleted.
    rb1.write_text(
        "---\ndoc_id: rb-a\ntitle: Disk Full v2\ndomain: storage\nasset_types: [NODE]\n---\n\n## Remediation\n- Rotate journals\n",
        encoding="utf-8",
    )
    # Remove rb-b -> orphan deleted.
    rb2.unlink()

    s3 = indexer.sync_runbooks_dir(rb_dir, collection="runbooks")
    assert s3.docs_scanned == 1 and s3.docs_updated == 1 and s3.stale_points_deleted == 3 and s3.upserted_points == 1

    retriever = KnowledgeRetriever(client=client)
    hits = retriever.search("Rotate journals", collection="runbooks", domain="storage")
    assert len(hits) == 1 and hits[0]["doc_id"] == "rb-a"
    assert retriever.search("DNS timeout", collection="runbooks", domain="network") == []


def test_pluggable_embedder_adapters_and_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    def _fake_urlopen(req: Any, timeout: float = 0) -> _FakeResp:
        _ = timeout
        if "embedContent" in req.full_url:
            assert req.headers["X-goog-api-key"] == "g-key"
            assert "key=" not in req.full_url
            return _FakeResp({"embedding": {"values": [0.1, 0.2, 0.3, 0.4]}})
        assert req.headers["Authorization"] == "Bearer o-key"
        return _FakeResp({"data": [{"index": 0, "embedding": [0.5, 0.5, 0.0, 0.0]}]})

    monkeypatch.setattr(emb_mod, "urlopen", _fake_urlopen)

    oai = OpenAIEmbedderProvider(base_url="http://local/v1", api_key="o-key", model_name="m1")
    dense, sp_idx, sp_val = oai.embed("postgres lock timeout")
    assert dense == [0.5, 0.5, 0.0, 0.0] and oai.dim == 4 and len(sp_idx) == len(sp_val) > 0

    gem_default = GeminiEmbedderProvider(api_key="g-key")
    assert gem_default.model_name == "gemini-embedding-001"
    assert gem_default.dim == 3072

    gem = GeminiEmbedderProvider(api_key="g-key", model_name="text-embedding-004")
    assert gem.dim == 768
    gdense, _, _ = gem.embed("oom killed")
    assert gdense == [0.1, 0.2, 0.3, 0.4] and gem.dim == 4

    # Unavailable fastembed gracefully falls back to LocalHybridEmbedder.
    monkeypatch.setattr(
        emb_mod,
        "FastEmbedLocalProvider",
        lambda **kwargs: (_ for _ in ()).throw(ImportError("no fastembed")),
    )
    fallback = create_embedder(EmbedderConfigV1(provider="fastembed_local"))
    assert isinstance(fallback, LocalHybridEmbedder)

    # When fallback is disabled, fastembed failure must fail closed.
    monkeypatch.setenv("EMBEDDER_ALLOW_HASH_FALLBACK", "false")
    with pytest.raises(RuntimeError, match="EMBEDDER_ALLOW_HASH_FALLBACK=false"):
        create_embedder(EmbedderConfigV1(provider="fastembed_local"))

    # Typos or unrecognized values must fail closed rather than silently enabling fallback.
    monkeypatch.setenv("EMBEDDER_ALLOW_HASH_FALLBACK", "fasle")
    with pytest.raises(ValueError, match="Invalid EMBEDDER_ALLOW_HASH_FALLBACK"):
        create_embedder(EmbedderConfigV1(provider="fastembed_local"))

    monkeypatch.setenv("EMBEDDER_ALLOW_HASH_FALLBACK", "0")
    with pytest.raises(RuntimeError, match="EMBEDDER_ALLOW_HASH_FALLBACK=false"):
        create_embedder(EmbedderConfigV1(provider="fastembed_local"))

    # Missing API key for gemini_api falls back when allowed, fails closed when disabled.
    monkeypatch.setenv("EMBEDDER_ALLOW_HASH_FALLBACK", "true")
    gem_fallback = create_embedder(EmbedderConfigV1(provider="gemini_api", api_key=""))
    assert isinstance(gem_fallback, LocalHybridEmbedder)
    monkeypatch.setenv("EMBEDDER_ALLOW_HASH_FALLBACK", "false")
    with pytest.raises(ValueError, match="api_key is required"):
        create_embedder(EmbedderConfigV1(provider="gemini_api", api_key=""))


def test_drift_store_and_prometheus_export() -> None:
    client = QdrantClient(":memory:")
    drift_store = InMemoryDriftStore()
    consumer = FeedbackFlywheelConsumer(
        indexer=KnowledgeIndexer(client=client),
        drift_store=drift_store,
    )
    consumer.handle_event({
        "incident_id": "inc-1",
        "label": "accurate",
        "verified_by_engineer": True,
        "confirmed_root_cause": "Memory leak",
        "effective_steps": ["Restart worker"],
        "submitted_at": "2026-12-30T00:00:00Z",
    })
    consumer.handle_event({
        "incident_id": "inc-2",
        "label": "wrong_rca",
        "verified_by_engineer": False,
        "submitted_at": "2026-12-30T00:01:00Z",
    })
    snap = drift_store.snapshot()
    assert snap["accurate"] == 1 and snap["indexed_total"] == 1 and snap["unverified_total"] == 1
    prom = render_prometheus_drift_metrics(snap)
    assert 'arimms_ai_feedback_total{label="accurate"} 1' in prom
    assert 'arimms_ai_feedback_verified_total{verified="false"} 1' in prom

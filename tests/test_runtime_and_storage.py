from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from ai_runtime.app import app
from contracts.v1 import InvestigationRequestV1
from eval.golden.synth import generate_synthetic_run
from storage.config_loader import load_bundle
from storage.layout import parse_experiment_id
from storage.manifest import Manifest, is_committed, read_manifest, write_manifest
from storage.store import ArtifactRef, InvalidPathError, LocalFSStore

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_atomic_write_crash_safety_and_traversal(tmp_path: Path) -> None:
    store = LocalFSStore(tmp_path)
    store.write_atomic("normalized/a.txt", b"v1")

    def boom(_tmp: Path, _final: Path) -> None:
        raise RuntimeError("crash before rename")

    crashing = LocalFSStore(tmp_path, before_rename_hook=boom)
    with pytest.raises(RuntimeError):
        crashing.write_atomic("normalized/a.txt", b"corrupt")

    assert store.read_bytes("normalized/a.txt") == b"v1"
    assert store.list_files() == ["normalized/a.txt"]

    for bad in ["../escape", "/abs/path", "\\abs\\win", "C:\\drive\\x"]:
        with pytest.raises(InvalidPathError):
            store.write_atomic(bad, b"x")


def test_manifest_commit_and_content_hash_determinism(tmp_path: Path) -> None:
    store = LocalFSStore(tmp_path)
    exp = parse_experiment_id("run-1/SCN-01/default/r0")
    d = f"normalized/table=metrics/{exp.partition_path()}"
    sha = store.write_atomic(f"{d}/part-1.parquet", b"parquet")

    _, ok = is_committed(store, d, "task-1")
    assert not ok

    m1 = Manifest(
        task_id="task-1",
        stage="normalize",
        subtype="metrics",
        run_id=exp.run_id,
        experiment_key=str(exp),
        inputs=[ArtifactRef("raw/x.gz", "abc", 10)],
        outputs=[ArtifactRef(f"{d}/part-1.parquet", sha, 7)],
        completed_at="2026-12-12T00:00:00Z",
    )
    write_manifest(store, d, m1)
    loaded, ok = is_committed(store, d, "task-1")
    assert ok and loaded is not None

    m2 = Manifest(
        task_id="task-1",
        stage="normalize",
        subtype="metrics",
        run_id=exp.run_id,
        experiment_key=str(exp),
        inputs=[ArtifactRef("raw/x.gz", "abc", 10)],
        outputs=[ArtifactRef(f"{d}/part-1.parquet", sha, 7)],
        completed_at="2026-12-12T09:00:00Z",
    )
    assert loaded.content_hash == m2.compute_content_hash()
    assert read_manifest(store, d).task_id == "task-1"


def test_synth_generator_determinism(tmp_path: Path) -> None:
    bundle = load_bundle(REPO_ROOT / "definitions", REPO_ROOT / "schemas" / "definitions")
    s1 = LocalFSStore(tmp_path / "run1")
    s2 = LocalFSStore(tmp_path / "run2")

    exps1 = generate_synthetic_run(s1, bundle, run_id="run-synth-01", seed=42)
    exps2 = generate_synthetic_run(s2, bundle, run_id="run-synth-01", seed=42)
    assert exps1 == exps2
    assert len(exps1) == 7

    files1 = [f for f in s1.list_files("normalized") if f.endswith(".parquet")]
    files2 = [f for f in s2.list_files("normalized") if f.endswith(".parquet")]
    assert files1 == files2 and len(files1) > 0
    for f in files1:
        h1 = hashlib.sha256(s1.read_bytes(f)).hexdigest()
        h2 = hashlib.sha256(s2.read_bytes(f)).hexdigest()
        assert h1 == h2


def test_ai_runtime_healthz_and_contract_smoke(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SRE_AGENT_DISPATCH_TOKEN", "smoke-dispatch-token")
    client = TestClient(app)
    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "service": "ai-runtime"}

    req = InvestigationRequestV1(incident_id="inc-001", asset_ref="host:node-01", title="CPU spike")
    post_resp = client.post(
        "/v1/investigations",
        headers={"Authorization": "Bearer smoke-dispatch-token"},
        json=req.model_dump(),
    )
    assert post_resp.status_code == 200
    body = post_resp.json()
    assert body["incident_id"] == "inc-001"
    assert body["status"] == "abstain"


def test_server_tool_registry_wires_lgtm_clients() -> None:
    from types import SimpleNamespace

    from contracts.common import EvidenceRef
    from contracts.v1 import MetricAvailabilityV1, ToolContextV1
    from snapshot_builder.clients.base import LogEntryRow, MetricPointRow, TraceSpanRow
    from snapshot_builder.server import _build_tool_registry_from_env

    class _FakeMetrics:
        def fetch_metrics_with_availability(self, nodes, window, *, groups=None):
            _ = (nodes, window, groups)
            return (
                [
                    MetricPointRow(
                        ts_ms=1000,
                        asset_ref="node:n1",
                        node_id="n1",
                        metric_name="host.cpu.utilization",
                        value=0.85,
                    )
                ],
                [EvidenceRef(source="prometheus", query_ref="cpu")],
                [
                    MetricAvailabilityV1(
                        metric_name="host.thermal.temp_c",
                        group="thermal_hardware",
                        status="missing_no_series",
                        series_count=0,
                    )
                ],
            )

    class _FakeLogs:
        def fetch_logs(self, nodes, window):
            _ = (nodes, window)
            return (
                [
                    LogEntryRow(
                        ts_ms=1000,
                        asset_ref="node:n1",
                        node_id="n1",
                        service="api",
                        severity="ERROR",
                        body="oom killed",
                    )
                ],
                [EvidenceRef(source="loki", query_ref="{node_id='n1'}")],
            )

    class _FakeTraces:
        def fetch_traces(self, nodes, window):
            _ = (nodes, window)
            return (
                [
                    TraceSpanRow(
                        trace_id="t1",
                        asset_ref="workload:api",
                        service="api",
                        start_ts_ms=1000,
                        duration_ms=250.0,
                        status_code="STATUS_CODE_ERROR",
                        http_status=500,
                    )
                ],
                [EvidenceRef(source="tempo", query_ref="api")],
            )

    fake_provider = SimpleNamespace(
        builder=SimpleNamespace(
            metrics_client=_FakeMetrics(),
            logs_client=_FakeLogs(),
            traces_client=_FakeTraces(),
        )
    )
    reg = _build_tool_registry_from_env(fake_provider, None, None)  # type: ignore[arg-type]
    import time

    ctx = ToolContextV1(
        run_id="run-test-1",
        actor_id="u1",
        actor_role="IT_ADMIN",
        allowed_permissions=["monitoring:read", "incident:read", "asset:read"],
        deadline_ts=time.monotonic() + 30.0,
    )

    m_res = reg.execute("c1", "query_metrics_catalog", {"asset_refs": ["node:n1"]}, ctx, {})
    assert m_res.ok is True
    assert m_res.data["series"]["node:n1|host.cpu.utilization"]["latest"] == 0.85
    assert "host.thermal.temp_c" in m_res.missing_metrics

    l_res = reg.execute("c2", "query_loki_logs", {"asset_ref": "node:n1", "service": "api"}, ctx, {})
    assert l_res.ok is True and len(l_res.data) == 1

    t_res = reg.execute("c3", "query_tempo_traces", {"service": "api", "only_errors": True}, ctx, {})
    assert t_res.ok is True and len(t_res.data) == 1


def test_seed_runbooks_retries_and_succeeds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from contracts.v1 import SyncStatsV1
    from knowledge.embedder import LocalHybridEmbedder
    from snapshot_builder.server import _seed_runbooks_if_configured

    rb_dir = tmp_path / "runbooks"
    rb_dir.mkdir()
    monkeypatch.setenv("QDRANT_SEED_RUNBOOKS_DIR", str(rb_dir))
    monkeypatch.setenv("QDRANT_RUNBOOKS_COLLECTION", "runbooks")

    attempts = {"count": 0}
    sleeps: list[float] = []

    class _FakeIndexer:
        def __init__(self, *, qdrant_url: str, embedder: object) -> None:
            _ = (qdrant_url, embedder)

        def sync_runbooks_dir(self, path: Path, collection: str = "runbooks") -> SyncStatsV1:
            assert path == rb_dir
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise ConnectionError("qdrant booting")
            return SyncStatsV1(
                collection=collection,
                docs_scanned=2,
                docs_updated=2,
                docs_skipped_unchanged=0,
                stale_points_deleted=0,
                upserted_points=6,
            )

    upserted = _seed_runbooks_if_configured(
        qdrant_url="http://qdrant:6333",
        embedder=LocalHybridEmbedder(),
        indexer_factory=_FakeIndexer,  # type: ignore[arg-type]
        sleep_fn=sleeps.append,
        max_attempts=3,
        retry_delay_s=0.1,
    )
    assert upserted == 6
    assert attempts["count"] == 2
    assert sleeps == [0.1]

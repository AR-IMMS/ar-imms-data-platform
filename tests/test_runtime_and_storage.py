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

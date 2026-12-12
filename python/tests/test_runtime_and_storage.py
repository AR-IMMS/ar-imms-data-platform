from __future__ import annotations

import hashlib
import json
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from arimms_dp.config import load_bundle
from arimms_dp.io.layout import parse_experiment_id
from arimms_dp.io.manifest import Manifest, is_committed, read_manifest, write_manifest
from arimms_dp.io.store import ArtifactRef, InvalidPathError, LocalFSStore
from arimms_dp.runtime.envelope import Envelope, compute_task_id
from arimms_dp.runtime.worker import JetStreamWorker, PermanentTaskError, TaskOutcome, WorkerConfig
from arimms_dp.synth.generator import generate_synthetic_run

REPO_ROOT = Path(__file__).resolve().parents[2]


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


class _FakeJS:
    def __init__(self) -> None:
        self.published: list[tuple[str, bytes]] = []

    async def publish(self, subject: str, payload: bytes) -> None:
        self.published.append((subject, payload))


class _FakeMsg:
    def __init__(self, env: Envelope, num_delivered: int = 1) -> None:
        self.data = json.dumps(env.to_dict()).encode("utf-8")
        self.metadata = SimpleNamespace(num_delivered=num_delivered)
        self.in_progress_calls = 0
        self.acked = False
        self.termed = False
        self.naked_delays: list[float] = []

    async def in_progress(self) -> None:
        self.in_progress_calls += 1

    async def ack(self) -> None:
        self.acked = True

    async def term(self) -> None:
        self.termed = True

    async def nak(self, delay: float = 0.0) -> None:
        self.naked_delays.append(delay)


@pytest.mark.asyncio
async def test_worker_sends_in_progress_heartbeat_for_blocking_thread_task() -> None:
    js = _FakeJS()
    worker = JetStreamWorker(
        js=js,
        cfg=WorkerConfig(consumer_name="align", ack_wait_s=0.18),
        handler=lambda _env: (time.sleep(0.55), TaskOutcome(manifest_dir="aligned/ok"))[1],
    )
    env = Envelope(
        task_id=compute_task_id("align", "", [], {}, "0.1.0", {"exp_key": "r1/SCN-01/d/r0"}),
        stage="align",
        run_id="r1",
        experiment_key="r1/SCN-01/d/r0",
    )
    msg = _FakeMsg(env)
    await worker.process_message(msg)

    assert msg.acked is True
    assert msg.termed is False
    assert msg.in_progress_calls >= 2
    assert len(js.published) == 1
    assert js.published[0][0] == "dp.evt.align.completed.r1"


@pytest.mark.asyncio
async def test_worker_moves_permanent_error_to_dlq() -> None:
    js = _FakeJS()

    def bad_handler(_env: Envelope) -> TaskOutcome:
        raise PermanentTaskError("corrupt parquet")

    worker = JetStreamWorker(
        js=js,
        cfg=WorkerConfig(consumer_name="enrich", ack_wait_s=1.0, max_deliver=3),
        handler=bad_handler,
    )
    env = Envelope(task_id="bad-1", stage="enrich", run_id="r1", experiment_key="r1/SCN-01/d/r0")
    msg = _FakeMsg(env, num_delivered=1)
    await worker.process_message(msg)

    assert msg.termed is True
    assert msg.acked is False
    subjects = [s for s, _ in js.published]
    assert "dp.dlq.enrich" in subjects
    assert "dp.evt.enrich.failed.r1" in subjects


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

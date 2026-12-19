from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone

from storage.config_loader import hash_canonical
from storage.store import ArtifactRef, NotFoundError, Store

MANIFEST_FILENAME = "_MANIFEST.json"
ENRICH_MANIFEST_FILENAME = "_ENRICH_MANIFEST.json"


@dataclass
class Manifest:
    task_id: str
    stage: str
    run_id: str
    experiment_key: str = ""
    subtype: str = ""
    schema_version: str = "1.0"
    inputs: list[ArtifactRef] = field(default_factory=list)
    definition_hashes: dict[str, str] = field(default_factory=dict)
    code_version: str = "0.1.0"
    row_counts: dict[str, int] = field(default_factory=dict)
    outputs: list[ArtifactRef] = field(default_factory=list)
    completed_at: str = ""
    content_hash: str = ""

    def canonical_payload(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "schema_version": self.schema_version,
            "task_id": self.task_id,
            "stage": self.stage,
            "run_id": self.run_id,
            "inputs": [a.to_dict() for a in sorted(self.inputs, key=lambda x: x.path)],
            "definition_hashes": dict(self.definition_hashes),
            "code_version": self.code_version,
            "outputs": [a.to_dict() for a in sorted(self.outputs, key=lambda x: x.path)],
            "completed_at": "0001-01-01T00:00:00Z",
            "content_hash": "",
        }
        if self.subtype:
            payload["subtype"] = self.subtype
        if self.experiment_key:
            payload["experiment_key"] = self.experiment_key
        if self.row_counts:
            payload["row_counts"] = dict(self.row_counts)
        return payload

    def compute_content_hash(self) -> str:
        full, _ = hash_canonical(self.canonical_payload())
        return full

    def to_dict(self) -> dict[str, object]:
        d: dict[str, object] = {
            "schema_version": self.schema_version,
            "task_id": self.task_id,
            "stage": self.stage,
            "run_id": self.run_id,
            "inputs": [a.to_dict() for a in self.inputs],
            "definition_hashes": dict(self.definition_hashes),
            "code_version": self.code_version,
            "outputs": [a.to_dict() for a in self.outputs],
            "completed_at": self.completed_at,
            "content_hash": self.content_hash,
        }
        if self.subtype:
            d["subtype"] = self.subtype
        if self.experiment_key:
            d["experiment_key"] = self.experiment_key
        if self.row_counts:
            d["row_counts"] = dict(self.row_counts)
        return d

    @classmethod
    def from_dict(cls, d: dict[str, object]) -> Manifest:
        return cls(
            schema_version=str(d.get("schema_version", "1.0")),
            task_id=str(d["task_id"]),
            stage=str(d["stage"]),
            subtype=str(d.get("subtype", "")),
            run_id=str(d["run_id"]),
            experiment_key=str(d.get("experiment_key", "")),
            inputs=[ArtifactRef.from_dict(x) for x in d.get("inputs", [])],  # type: ignore[arg-type]
            definition_hashes={str(k): str(v) for k, v in dict(d.get("definition_hashes", {})).items()},  # type: ignore[arg-type]
            code_version=str(d.get("code_version", "")),
            row_counts={str(k): int(v) for k, v in dict(d.get("row_counts", {})).items()},  # type: ignore[arg-type]
            outputs=[ArtifactRef.from_dict(x) for x in d.get("outputs", [])],  # type: ignore[arg-type]
            completed_at=str(d.get("completed_at", "")),
            content_hash=str(d.get("content_hash", "")),
        )


def write_manifest(
    store: Store,
    directory: str,
    manifest: Manifest,
    filename: str = MANIFEST_FILENAME,
) -> str:
    if not manifest.completed_at:
        manifest.completed_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    manifest.content_hash = manifest.compute_content_hash()
    raw = (json.dumps(manifest.to_dict(), indent=2) + "\n").encode("utf-8")
    return store.write_atomic(f"{directory}/{filename}", raw)


def read_manifest(
    store: Store,
    directory: str,
    filename: str = MANIFEST_FILENAME,
) -> Manifest:
    raw = store.read_bytes(f"{directory}/{filename}")
    data = json.loads(raw.decode("utf-8"))
    m = Manifest.from_dict(data)
    expected = m.compute_content_hash()
    if m.content_hash != expected:
        raise ValueError(f"corrupt manifest in {directory}/{filename}: {m.content_hash} != {expected}")
    return m


def is_committed(
    store: Store,
    directory: str,
    expected_task_id: str = "",
    filename: str = MANIFEST_FILENAME,
) -> tuple[Manifest | None, bool]:
    try:
        m = read_manifest(store, directory, filename=filename)
    except NotFoundError:
        return None, False
    if expected_task_id and m.task_id != expected_task_id:
        return m, False
    for out in m.outputs:
        if not store.exists(out.path):
            return None, False
    return m, True


def compute_task_id(
    stage: str,
    subtype: str,
    inputs: list[ArtifactRef],
    definition_hashes: dict[str, str],
    code_version: str,
    params: dict[str, object] | None = None,
) -> str:
    """Compute a deterministic SHA-256 task/lineage ID for manifest commits."""
    payload = {
        "stage": stage,
        "subtype": subtype,
        "inputs": [a.to_dict() for a in sorted(inputs, key=lambda x: x.path)],
        "definition_hashes": dict(definition_hashes),
        "code_version": code_version,
        "params": params or {},
    }
    full, _ = hash_canonical(payload)
    return full

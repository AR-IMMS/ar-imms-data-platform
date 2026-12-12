from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from arimms_dp.config import canonical_json
from arimms_dp.io.store import ArtifactRef


@dataclass
class Envelope:
    task_id: str
    stage: str
    run_id: str
    subtype: str = ""
    experiment_key: str = ""
    inputs: list[ArtifactRef] = field(default_factory=list)
    definition_hashes: dict[str, str] = field(default_factory=dict)
    code_version: str = "0.1.0"
    params: dict[str, Any] = field(default_factory=dict)
    not_before: str | None = None
    created_at: str = ""

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> Envelope:
        return cls(
            task_id=str(d["task_id"]),
            stage=str(d["stage"]),
            subtype=str(d.get("subtype", "")),
            run_id=str(d["run_id"]),
            experiment_key=str(d.get("experiment_key", "")),
            inputs=[ArtifactRef.from_dict(x) for x in d.get("inputs", [])],
            definition_hashes={str(k): str(v) for k, v in dict(d.get("definition_hashes", {})).items()},
            code_version=str(d.get("code_version", "")),
            params=dict(d.get("params") or {}),
            not_before=d.get("not_before"),
            created_at=str(d.get("created_at", "")),
        )

    def to_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {
            "task_id": self.task_id,
            "stage": self.stage,
            "run_id": self.run_id,
            "inputs": [x.to_dict() for x in self.inputs],
            "definition_hashes": dict(self.definition_hashes),
            "code_version": self.code_version,
            "created_at": self.created_at,
        }
        if self.subtype:
            d["subtype"] = self.subtype
        if self.experiment_key:
            d["experiment_key"] = self.experiment_key
        if self.params:
            d["params"] = dict(self.params)
        if self.not_before:
            d["not_before"] = self.not_before
        return d


@dataclass
class EventEnvelope:
    task_id: str
    stage: str
    outcome: str
    run_id: str
    subtype: str = ""
    experiment_key: str = ""
    manifest_dir: str = ""
    error: str = ""
    at: str = ""

    def to_dict(self) -> dict[str, Any]:
        ts = self.at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        d: dict[str, Any] = {
            "task_id": self.task_id,
            "stage": self.stage,
            "outcome": self.outcome,
            "run_id": self.run_id,
            "at": ts,
        }
        if self.subtype:
            d["subtype"] = self.subtype
        if self.experiment_key:
            d["experiment_key"] = self.experiment_key
        if self.manifest_dir:
            d["manifest_dir"] = self.manifest_dir
        if self.error:
            d["error"] = self.error
        return d


def event_subject(stage: str, subtype: str, outcome: str, run_id: str) -> str:
    s = f"{stage}.{subtype}" if subtype else stage
    safe_run = run_id.replace(".", "_").replace(" ", "_").replace("/", "_")
    return f"dp.evt.{s}.{outcome}.{safe_run}"


def dlq_subject(stage: str, subtype: str = "") -> str:
    return f"dp.dlq.{stage}.{subtype}" if subtype else f"dp.dlq.{stage}"


def compute_task_id(
    stage: str,
    subtype: str,
    inputs: list[ArtifactRef],
    def_hashes: dict[str, str],
    code_version: str,
    params: dict[str, Any],
) -> str:
    sorted_inputs = [
        a.to_dict() for a in sorted(inputs, key=lambda x: (x.path, x.sha256))
    ]
    payload = {
        "stage": stage,
        "subtype": subtype,
        "inputs": sorted_inputs,
        "definition_hashes": dict(def_hashes),
        "code_version": code_version,
        "params": dict(params),
    }
    return hashlib.sha256(canonical_json(payload)).hexdigest()[:24]

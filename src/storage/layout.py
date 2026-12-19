from __future__ import annotations

import re
from dataclasses import dataclass

_SAFE_SEG_RE = re.compile(r"^[A-Za-z0-9._-]+$")


@dataclass(frozen=True)
class ExperimentKey:
    run_id: str
    scenario: str
    variant: str
    repeat: int

    def __str__(self) -> str:
        return f"{self.run_id}/{self.scenario}/{self.variant}/r{self.repeat}"

    def partition_path(self) -> str:
        return (
            f"run_id={self.run_id}/scenario={self.scenario}/"
            f"variant={self.variant}/repeat={self.repeat}"
        )


def parse_experiment_id(experiment_id: str) -> ExperimentKey:
    parts = experiment_id.strip().split("/")
    if len(parts) != 4:
        raise ValueError(f"invalid experiment_id {experiment_id!r}: expected 4 segments")
    for seg in parts[:3]:
        if not _SAFE_SEG_RE.match(seg) or seg in {".", ".."}:
            raise ValueError(f"unsafe segment {seg!r} in experiment_id {experiment_id!r}")
    rep_str = parts[3]
    if not rep_str.startswith("r"):
        raise ValueError(f"invalid repeat segment {rep_str!r}")
    rep = int(rep_str[1:])
    if rep < 0:
        raise ValueError(f"negative repeat in {experiment_id!r}")
    return ExperimentKey(run_id=parts[0], scenario=parts[1], variant=parts[2], repeat=rep)


def sanitize_token(s: str) -> str:
    return s.replace("/", "_").replace(":", "_").replace(" ", "_")


def normalized_dir(table: str, exp: ExperimentKey) -> str:
    return f"normalized/table={table}/{exp.partition_path()}"


def aligned_dir(step: str, exp: ExperimentKey) -> str:
    return f"aligned/step={step}/{exp.partition_path()}"


def features_dir(feature_set_id: str, short8: str, exp: ExperimentKey) -> str:
    return f"features/set={feature_set_id}-{short8}/{exp.partition_path()}"


def labels_dir(label_set_id: str, short8: str, exp: ExperimentKey) -> str:
    return f"labels/set={label_set_id}-{short8}/{exp.partition_path()}"


def quality_report_path(run_id: str) -> str:
    return f"evaluations/quality-{run_id}/quality.json"


def dataset_dir(dataset_id: str) -> str:
    return f"datasets/{dataset_id}"


def evaluation_dir(eval_id: str) -> str:
    return f"evaluations/{eval_id}"

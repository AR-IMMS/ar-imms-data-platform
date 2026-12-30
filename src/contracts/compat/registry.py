"""Single centralized entry point for versioned contract parsing and schema export.

Consumers in ``arimms_dp`` and ``ai_runtime`` should always operate on the
canonical latest model version. When older artifacts (e.g., R2 Golden
Snapshots) are loaded after a breaking major bump, add the upcaster here rather
than scattering version checks across business logic.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from contracts.v1 import (
    EvidenceRequestV1,
    IncidentBriefV1,
    IncidentCaseV1,
    IncidentSnapshotV1,
    InvestigationRequestV1,
    OperatorFeedbackV1,
    ReleaseManifestV1,
    RunbookChunkV1,
)

V1_MODELS: dict[str, type[BaseModel]] = {
    "investigation_request": InvestigationRequestV1,
    "incident_snapshot": IncidentSnapshotV1,
    "evidence_request": EvidenceRequestV1,
    "incident_brief": IncidentBriefV1,
    "runbook_chunk": RunbookChunkV1,
    "incident_case": IncidentCaseV1,
    "operator_feedback": OperatorFeedbackV1,
    "release_manifest": ReleaseManifestV1,
}

_SCHEMA_FILE_MAP: dict[str, str] = {
    "incident-snapshot.schema.json": "incident_snapshot",
    "evidence-request.schema.json": "evidence_request",
    "incident-brief.schema.json": "incident_brief",
    "operator-feedback.schema.json": "operator_feedback",
}


def parse_versioned(kind: str, payload: dict[str, Any]) -> BaseModel:
    """Validate and parse a contract payload into its canonical model version.

    Args:
        kind: Registered contract key (e.g., ``'incident_snapshot'``).
        payload: Decoded JSON dictionary containing optional ``schema`` / ``schema_version``.

    Returns:
        Validated canonical Pydantic model instance.

    Raises:
        KeyError: If ``kind`` is not registered.
        ValueError: If the payload carries an unsupported major version.
    """
    if kind not in V1_MODELS:
        raise KeyError(f"Unknown contract kind: {kind!r}")

    raw_version = str(payload.get("schema_version") or payload.get("schema") or "1.0")
    major = raw_version.split(".", maxsplit=1)[0].lstrip("v")
    if major != "1":
        raise ValueError(
            f"Unsupported major schema version {raw_version!r} for contract {kind!r}"
        )
    return V1_MODELS[kind].model_validate(payload)


def export_v1_json_schemas(out_dir: Path) -> list[Path]:
    """Export canonical v1 JSON Schemas to ``out_dir`` for cross-repo parity.

    Args:
        out_dir: Target directory (created if missing).

    Returns:
        List of written schema file paths.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for filename, kind in _SCHEMA_FILE_MAP.items():
        schema = V1_MODELS[kind].model_json_schema(by_alias=True)
        schema["$schema"] = "https://json-schema.org/draft/2020-12/schema"
        target = out_dir / filename
        target.write_text(json.dumps(schema, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        written.append(target)
    return written

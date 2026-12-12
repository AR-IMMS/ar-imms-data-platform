from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Any

import jsonschema


@lru_cache(maxsize=4)
def _load_toolset_schema(schema_path: str) -> dict[str, Any]:
    with open(schema_path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def validate_investigation_report(report_payload: dict[str, Any], schemas_dir: Path) -> None:
    """Validate an InvestigationReport payload against the Draft 2020-12 contract."""
    schema_file = (schemas_dir / "ai-sre" / "readonly-toolset-v1.schema.json").resolve()
    schema_doc = _load_toolset_schema(str(schema_file))
    subschema = {
        "$schema": schema_doc["$schema"],
        "$defs": schema_doc["$defs"],
        "$ref": "#/$defs/InvestigationReport",
    }
    jsonschema.Draft202012Validator(subschema).validate(report_payload)

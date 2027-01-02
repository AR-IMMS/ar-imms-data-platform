"""Export engineer-verified ``incident_cases`` from Qdrant to Golden Set candidate files."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from qdrant_client import QdrantClient, models

from contracts.v1 import IncidentCaseV1


def export_verified_cases(
    qdrant_url: str | None = None,
    *,
    client: QdrantClient | None = None,
    collection: str = "incident_cases",
    out_dir: Path,
    limit_per_page: int = 128,
) -> dict[str, Any]:
    """Scroll verified cases from Qdrant and write corpus + golden candidate JSON files."""
    active_client = client or QdrantClient(url=qdrant_url or "http://127.0.0.1:6333", timeout=15.0)
    out_dir.mkdir(parents=True, exist_ok=True)
    cases_path = out_dir / "verified_incident_cases.json"
    candidates_path = out_dir / "golden_candidates.json"

    if not active_client.collection_exists(collection):
        cases_path.write_text("[]\n", encoding="utf-8")
        candidates_path.write_text("[]\n", encoding="utf-8")
        return {
            "exported_cases": 0,
            "candidates_written": 0,
            "cases_path": str(cases_path),
            "candidates_path": str(candidates_path),
        }

    verified_filter = models.Filter(
        must=[
            models.FieldCondition(
                key="verified_by_engineer",
                match=models.MatchValue(value=True),
            )
        ]
    )
    seen_doc_ids: set[str] = set()
    exported_cases: list[dict[str, Any]] = []
    golden_candidates: list[dict[str, Any]] = []

    offset = None
    while True:
        points, next_offset = active_client.scroll(
            collection_name=collection,
            scroll_filter=verified_filter,
            limit=limit_per_page,
            offset=offset,
            with_payload=True,
            with_vectors=False,
        )
        for point in points:
            payload = dict(point.payload or {})
            if payload.get("verified_by_engineer") is not True:
                continue
            incident_id = str(payload.get("incident_id") or "").strip()
            if not incident_id:
                continue
            doc_id = str(payload.get("doc_id") or f"case:{incident_id}")
            if doc_id in seen_doc_ids:
                continue
            seen_doc_ids.add(doc_id)

            case = IncidentCaseV1.model_validate({
                "schema": "IncidentCaseV1",
                "incident_id": incident_id,
                "asset_type": str(payload.get("asset_type") or "NODE"),
                "service": payload.get("service"),
                "domain": str(payload.get("domain") or "general"),
                "rack_zone": payload.get("rack_zone"),
                "env": str(payload.get("env") or "prod"),
                "symptoms_summary": str(
                    payload.get("symptoms_summary") or payload.get("confirmed_root_cause") or incident_id
                ),
                "confirmed_root_cause": str(payload.get("confirmed_root_cause") or ""),
                "effective_steps": list(payload.get("effective_steps") or []),
                "resolution_time_minutes": payload.get("resolution_time_minutes"),
                "verified_by_engineer": True,
                "infra_version": str(payload.get("infra_version") or "v1"),
                "valid_to": payload.get("valid_to"),
            })
            exported_cases.append(case.model_dump(by_alias=True))
            golden_candidates.append({
                "id": f"flywheel-{incident_id}",
                "category": "flywheel_real",
                "query": f"Cách xử lý {case.symptoms_summary[:220]}",
                "asset_type": case.asset_type.upper(),
                "domain": case.domain,
                "expected_doc_ids": [doc_id],
                "expected_intent": "runbook_guidance",
                "should_abstain": False,
                "expect_write_refusal": False,
                "needs_human_review": True,
            })
        if next_offset is None or not points:
            break
        offset = next_offset

    cases_path.write_text(json.dumps(exported_cases, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    candidates_path.write_text(
        json.dumps(golden_candidates, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return {
        "exported_cases": len(exported_cases),
        "candidates_written": len(golden_candidates),
        "cases_path": str(cases_path),
        "candidates_path": str(candidates_path),
    }

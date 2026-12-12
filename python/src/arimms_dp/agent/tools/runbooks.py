from __future__ import annotations

import math
import re
from collections import Counter
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

from arimms_dp.agent.contracts import ChecklistDraftItem, CoverageMetadata, ToolResponseEnvelope
from arimms_dp.agent.tools.base import ToolContext, ToolSpec, make_query_ref, missing_envelope

_TOKEN_RE = re.compile(r"[a-z0-9_]+")
_FRONT_MATTER_RE = re.compile(r"^---\s*\n(.*?)\n---\s*\n(.*)$", re.DOTALL)


def _tokenize(text: str) -> list[str]:
    return [t for t in _TOKEN_RE.findall(text.lower()) if len(t) > 1]


@dataclass(frozen=True)
class RunbookDoc:
    runbook_id: str
    title: str
    scenarios: list[str]
    symptoms: list[str]
    asset_types: list[str]
    steps: list[ChecklistDraftItem]
    body: str
    tokens: list[str]


@lru_cache(maxsize=4)
def load_runbooks(definitions_dir_str: str) -> list[RunbookDoc]:
    runbooks_dir = Path(definitions_dir_str) / "runbooks"
    if not runbooks_dir.is_dir():
        return []
    docs: list[RunbookDoc] = []
    for path in sorted(runbooks_dir.glob("*.md")):
        raw = path.read_text(encoding="utf-8")
        m = _FRONT_MATTER_RE.match(raw)
        if not m:
            continue
        meta = yaml.safe_load(m.group(1)) or {}
        body = m.group(2).strip()
        rid = str(meta.get("id") or path.stem)
        title = str(meta.get("title") or rid)
        scenarios = [str(s) for s in meta.get("scenarios", [])]
        symptoms = [str(s) for s in meta.get("symptoms", [])]
        asset_types = [str(a).upper() for a in meta.get("asset_types", [])]
        steps: list[ChecklistDraftItem] = []
        for raw_step in meta.get("steps", []):
            steps.append(
                ChecklistDraftItem(
                    step_id=str(raw_step["step_id"]),
                    title=str(raw_step["title"]),
                    runbook_ref=rid,
                    risk=str(raw_step.get("risk", "LOW")).upper(),  # type: ignore[arg-type]
                )
            )
        weighted_text = " ".join(
            [title, title, " ".join(scenarios), " ".join(scenarios), " ".join(symptoms), " ".join(symptoms), body]
        )
        docs.append(
            RunbookDoc(
                runbook_id=rid,
                title=title,
                scenarios=scenarios,
                symptoms=symptoms,
                asset_types=asset_types,
                steps=steps,
                body=body,
                tokens=_tokenize(weighted_text),
            )
        )
    return docs


def rank_runbooks_bm25(
    docs: list[RunbookDoc],
    query: str,
    asset_type: str | None = None,
    symptoms: list[str] | None = None,
    k: int = 3,
) -> list[tuple[RunbookDoc, float]]:
    if not docs:
        return []
    q_parts = [query]
    if symptoms:
        q_parts.extend(symptoms)
    q_tokens = _tokenize(" ".join(q_parts))
    if not q_tokens:
        q_tokens = ["generic", "triage"]

    n_docs = len(docs)
    avg_dl = sum(len(d.tokens) for d in docs) / max(1, n_docs)
    df: Counter[str] = Counter()
    tfs: list[Counter[str]] = []
    for d in docs:
        c = Counter(d.tokens)
        tfs.append(c)
        for tok in set(d.tokens):
            df[tok] += 1

    k1 = 1.5
    b = 0.75
    scored: list[tuple[RunbookDoc, float]] = []
    norm_asset_type = asset_type.upper() if asset_type else None

    for d, tf in zip(docs, tfs):
        dl = len(d.tokens)
        score = 0.0
        for tok in q_tokens:
            f = tf.get(tok, 0)
            if f == 0:
                continue
            idf = math.log((n_docs - df[tok] + 0.5) / (df[tok] + 0.5) + 1.0)
            denom = f + k1 * (1.0 - b + b * (dl / max(1.0, avg_dl)))
            score += idf * ((f * (k1 + 1.0)) / denom)
        if norm_asset_type and norm_asset_type in d.asset_types:
            score += 0.25
        scored.append((d, round(score, 6)))

    scored.sort(key=lambda item: (-item[1], item[0].runbook_id))
    return scored[: max(1, min(5, k))]


async def _handle_search_runbooks(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    query = str(args["query"])
    asset_type = args.get("asset_type")
    symptoms = [str(s) for s in args.get("symptoms") or []]
    k = max(1, min(5, int(args.get("k", 3))))
    qref = make_query_ref("search_runbooks", {"query": query, "asset_type": asset_type, "symptoms": symptoms, "k": k})

    docs = load_runbooks(str(ctx.settings.definitions_dir.resolve()))
    if not docs:
        return missing_envelope(qref, f"No runbooks found under {ctx.settings.definitions_dir / 'runbooks'}")

    ranked = rank_runbooks_bm25(docs, query=query, asset_type=asset_type, symptoms=symptoms, k=k)
    matches = [
        {
            "runbook_id": doc.runbook_id,
            "title": doc.title,
            "score": score,
            "scenarios": doc.scenarios,
            "steps": [s.model_dump() for s in doc.steps],
        }
        for doc, score in ranked
    ]
    return ToolResponseEnvelope(
        data={"query": query, "matches": matches},
        coverage=CoverageMetadata(status="ok"),
        truncated=False,
        query_ref=qref,
    )


SEARCH_RUNBOOKS_SPEC = ToolSpec(
    name="search_runbooks",
    description="Retrieve human-actionable remediation runbooks via BM25 over static Markdown SOPs.",
    parameters_schema={
        "type": "object",
        "properties": {
            "query": {"type": "string"},
            "asset_type": {"type": "string"},
            "symptoms": {"type": "array", "items": {"type": "string"}},
            "k": {"type": "integer", "minimum": 1, "maximum": 5},
        },
        "required": ["query"],
    },
    handler=_handle_search_runbooks,
)

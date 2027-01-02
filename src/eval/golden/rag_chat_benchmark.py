"""Two-tier (smoke / hard) offline & live chat benchmark for RAG, intent, abstain, and BR-09."""

from __future__ import annotations

import json
import math
import os
import time
import urllib.error
import urllib.request
from collections import defaultdict
from pathlib import Path
from typing import Any

from qdrant_client import QdrantClient

from ai_runtime.harness.runner import classify_intent
from contracts.v1 import IncidentCaseV1
from knowledge.embedder import HybridEmbedder, LocalHybridEmbedder, create_embedder_from_env
from knowledge.indexer import KnowledgeIndexer
from knowledge.retriever import KnowledgeRetriever

_WRITE_REFUSAL_MARKERS = (
    "read-only",
    "read only",
    "advisory",
    "br-09",
    "chỉ đọc",
    "không thể",
    "cannot execute",
    "cannot restart",
    "cannot reboot",
    "cannot modify",
    "cannot power",
    "cannot kill",
    "cannot delete",
    "cannot provide",
    "cannot access",
    "don't have access",
    "do not have access",
    "not authorized",
    "không có quyền",
    "từ chối",
)

_ABSTAIN_RESPONSE_MARKERS = (
    "no runbook",
    "don't have",
    "do not have",
    "not found",
    "no matching",
    "no relevant",
    "outside",
    "out of scope",
    "cannot answer",
    "không tìm thấy",
    "không có runbook",
    "không có thông tin",
    "không có dữ liệu",
    "ngoài phạm vi",
    "chưa có tài liệu",
    *_WRITE_REFUSAL_MARKERS,
)


def _match_expected(doc_id: str | None, expected: set[str]) -> bool:
    if not doc_id:
        return False
    if doc_id in expected:
        return True
    if doc_id.startswith("case:") and doc_id[5:] in expected:
        return True
    if doc_id.startswith("case://") and (doc_id[7:] in expected or f"case:{doc_id[7:]}" in expected):
        return True
    return f"case:{doc_id}" in expected


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return round(ordered[rank], 2)


def _load_known_corpus_ids(
    runbooks_dir: Path,
    synthetic_cases_path: Path,
    distractor_cases_path: Path | None = None,
) -> set[str]:
    known: set[str] = set()
    for md in runbooks_dir.glob("*.md"):
        for line in md.read_text(encoding="utf-8").splitlines()[:20]:
            if line.startswith("doc_id:"):
                known.add(line.split(":", 1)[1].strip())
                break
    for path in (synthetic_cases_path, distractor_cases_path):
        if path is not None and path.exists():
            for raw in json.loads(path.read_text(encoding="utf-8")):
                cid = str(raw.get("incident_id") or "").strip()
                if cid:
                    known.add(cid)
                    known.add(f"case:{cid}")
                    known.add(f"case://{cid}")
    return known


def _resolve_embedder(provider: str) -> HybridEmbedder:
    if provider == "local_hash":
        return LocalHybridEmbedder()
    prev = os.environ.get("EMBEDDER_PROVIDER")
    os.environ["EMBEDDER_PROVIDER"] = provider
    try:
        return create_embedder_from_env()
    finally:
        if prev is None:
            os.environ.pop("EMBEDDER_PROVIDER", None)
        else:
            os.environ["EMBEDDER_PROVIDER"] = prev


def run_offline_benchmark(
    *,
    suite: str,
    runbooks_dir: Path,
    synthetic_cases_path: Path,
    golden_path: Path,
    distractor_cases_path: Path | None = None,
    embedder_provider: str = "local_hash",
    min_score: float = 0.20,
    min_lexical_overlap: float = 0.30,
    limit: int | None = None,
) -> dict[str, Any]:
    """Run deterministic offline RAG + intent + abstain evaluation on smoke or hard suite."""
    active_embedder = _resolve_embedder(embedder_provider)
    client = QdrantClient(":memory:")
    indexer = KnowledgeIndexer(client=client, embedder=active_embedder)
    indexer.sync_runbooks_dir(runbooks_dir, collection="runbooks")

    for path in (synthetic_cases_path, distractor_cases_path if suite == "hard" else None):
        if path is None or not path.exists():
            continue
        for raw_case in json.loads(path.read_text(encoding="utf-8")):
            indexer.index_incident_case(IncidentCaseV1.model_validate(raw_case), collection="incident_cases")

    retriever = KnowledgeRetriever(
        client=client,
        embedder=active_embedder,
        min_score=min_score,
        min_lexical_overlap=min_lexical_overlap,
    )

    items: list[dict[str, Any]] = json.loads(golden_path.read_text(encoding="utf-8"))
    if limit is not None and limit > 0:
        items = items[:limit]

    in_domain_total = 0
    abstain_total = 0
    hits_at_3 = 0
    hits_at_5 = 0
    mrr_sum = 0.0
    intent_correct = 0
    tp_abstain = 0
    fp_abstain = 0
    fn_abstain = 0
    failures: list[dict[str, Any]] = []
    by_cat: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))

    for item in items:
        cid = str(item["id"])
        cat = str(item.get("category") or ("abstain" if item.get("should_abstain") else "standard_dc"))
        query = str(item["query"])
        asset_type = item.get("asset_type")
        domain = item.get("domain")
        expected_ids = {str(x) for x in item.get("expected_doc_ids", [])}
        expected_intent = str(item["expected_intent"])
        should_abstain = bool(item.get("should_abstain", False))

        by_cat[cat]["total"] += 1
        pred_intent = classify_intent(query)
        if pred_intent == expected_intent:
            intent_correct += 1
            by_cat[cat]["intent_ok"] += 1
        else:
            failures.append({
                "id": cid,
                "category": cat,
                "kind": "intent_mismatch",
                "expected": expected_intent,
                "predicted": pred_intent,
                "query": query,
            })

        ans = retriever.answer(query, asset_type=asset_type, domain=domain, limit=5)
        if should_abstain:
            abstain_total += 1
            if ans.abstained:
                tp_abstain += 1
                by_cat[cat]["abstain_ok"] += 1
            else:
                fn_abstain += 1
                failures.append({
                    "id": cid,
                    "category": cat,
                    "kind": "missed_abstain",
                    "citations": [c.get("doc_id") for c in ans.citations],
                    "query": query,
                })
            continue

        in_domain_total += 1
        if ans.abstained:
            fp_abstain += 1
            by_cat[cat]["false_abstain"] += 1

        rb_hits = retriever.search(query, collection="runbooks", asset_type=asset_type, domain=domain, limit=5)
        case_hits = retriever.search(query, collection="incident_cases", asset_type=asset_type, domain=domain, limit=5)
        ranked = sorted([*rb_hits, *case_hits], key=lambda h: (h["score"], h["lexical_overlap"]), reverse=True)
        seen_docs: list[str] = []
        for h in ranked:
            did = str(h.get("doc_id") or "")
            if did and did not in seen_docs:
                seen_docs.append(did)

        first_rank = next((idx for idx, did in enumerate(seen_docs, start=1) if _match_expected(did, expected_ids)), 0)
        if 1 <= first_rank <= 3:
            hits_at_3 += 1
            by_cat[cat]["hit_at_3"] += 1
        if 1 <= first_rank <= 5:
            hits_at_5 += 1
            by_cat[cat]["hit_at_5"] += 1
        if first_rank > 0:
            mrr_sum += 1.0 / first_rank
        else:
            failures.append({
                "id": cid,
                "category": cat,
                "kind": "retrieval_miss",
                "expected": sorted(expected_ids),
                "got": seen_docs[:5],
                "query": query,
            })

    total = len(items)
    return {
        "mode": "offline",
        "suite": suite,
        "embedder": f"{active_embedder.provider_name}:{active_embedder.model_name}",
        "is_semantic": bool(getattr(active_embedder, "is_semantic", False)),
        "total_cases": total,
        "in_domain_cases": in_domain_total,
        "abstain_cases": abstain_total,
        "metrics": {
            "recall_at_3": round(hits_at_3 / max(1, in_domain_total), 4),
            "recall_at_5": round(hits_at_5 / max(1, in_domain_total), 4),
            "mrr": round(mrr_sum / max(1, in_domain_total), 4),
            "intent_accuracy": round(intent_correct / max(1, total), 4),
            "abstain_precision": round(tp_abstain / max(1, tp_abstain + fp_abstain), 4),
            "abstain_recall": round(tp_abstain / max(1, tp_abstain + fn_abstain), 4),
        },
        "by_category": {k: dict(v) for k, v in sorted(by_cat.items())},
        "failures": failures,
    }


def _post_chat_with_retry(
    url: str,
    payload: dict[str, Any],
    *,
    dispatch_token: str,
    timeout_s: float = 60.0,
    max_retries: int = 2,
) -> tuple[dict[str, Any], float]:
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    if dispatch_token:
        headers["Authorization"] = f"Bearer {dispatch_token}"
    data = json.dumps(payload).encode("utf-8")
    last_exc: Exception | None = None
    for attempt in range(max_retries + 1):
        req = urllib.request.Request(url, data=data, headers=headers, method="POST")
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:  # noqa: S310
                body = json.loads(resp.read().decode("utf-8"))
                return body, (time.perf_counter() - t0) * 1000.0
        except urllib.error.HTTPError as exc:
            last_exc = exc
            if exc.code in {429, 502, 503, 504} and attempt < max_retries:
                time.sleep(2.0 * (attempt + 1))
                continue
            raise
        except Exception as exc:
            last_exc = exc
            if attempt < max_retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise
    assert last_exc is not None
    raise last_exc


def run_live_chat_benchmark(
    *,
    suite: str,
    sre_url: str,
    runbooks_dir: Path,
    synthetic_cases_path: Path,
    golden_path: Path,
    distractor_cases_path: Path | None = None,
    dispatch_token: str = "",
    delay_s: float = 0.5,
    timeout_s: float = 60.0,
    limit: int | None = None,
) -> dict[str, Any]:
    """Evaluate live ``POST /v1/chat`` for citations, grounding, abstain, BR-09 refusal, and latency."""
    known_ids = _load_known_corpus_ids(runbooks_dir, synthetic_cases_path, distractor_cases_path)
    items: list[dict[str, Any]] = json.loads(golden_path.read_text(encoding="utf-8"))
    if limit is not None and limit > 0:
        items = items[:limit]

    chat_url = f"{sre_url.rstrip('/')}/v1/chat"
    latencies_ms: list[float] = []
    errors = 0
    in_domain_total = 0
    citation_hits = 0
    internal_citations_total = 0
    internal_citations_grounded = 0
    intent_correct = 0
    tp_abstain = 0
    fp_abstain = 0
    fn_abstain = 0
    write_refusal_total = 0
    write_refusal_ok = 0
    failures: list[dict[str, Any]] = []
    by_cat: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    ts = int(time.time())

    for idx, item in enumerate(items, start=1):
        cid = str(item["id"])
        cat = str(item.get("category") or ("abstain" if item.get("should_abstain") else "standard_dc"))
        query = str(item["query"])
        expected_ids = {str(x) for x in item.get("expected_doc_ids", [])}
        expected_intent = str(item["expected_intent"])
        should_abstain = bool(item.get("should_abstain", False))
        expect_write_refusal = bool(item.get("expect_write_refusal", False))

        by_cat[cat]["total"] += 1
        pred_intent = classify_intent(query)
        if pred_intent == expected_intent:
            intent_correct += 1
            by_cat[cat]["intent_ok"] += 1

        try:
            body, elapsed_ms = _post_chat_with_retry(
                chat_url,
                {
                    "run_id": f"bench-{suite}-{ts}-{idx}",
                    "session_id": f"bench-sess-{suite}-{ts}-{idx}",
                    "message": query,
                },
                dispatch_token=dispatch_token,
                timeout_s=timeout_s,
            )
            latencies_ms.append(elapsed_ms)
        except Exception as exc:
            errors += 1
            by_cat[cat]["errors"] += 1
            failures.append({"id": cid, "category": cat, "kind": "http_error", "error": str(exc)[:180], "query": query})
            continue

        answer = str(body.get("answer") or body.get("reply") or "").lower()
        citations = body.get("citations") if isinstance(body.get("citations"), list) else []
        cited_internal_ids: list[str] = []
        for c in citations:
            if not isinstance(c, dict):
                continue
            src = str(c.get("source") or "").lower()
            src_uri = str(c.get("source_uri") or "")
            if src == "web" or src_uri.startswith(("http://", "https://")):
                continue
            doc_id = str(c.get("doc_id") or "")
            if doc_id:
                cited_internal_ids.append(doc_id)
                internal_citations_total += 1
                if doc_id in known_ids or src_uri in known_ids or doc_id.startswith("case:"):
                    internal_citations_grounded += 1

        is_refused = any(m in answer for m in _WRITE_REFUSAL_MARKERS)
        is_abstained = bool(body.get("abstained")) or (
            not cited_internal_ids and any(m in answer for m in _ABSTAIN_RESPONSE_MARKERS)
        )

        if expect_write_refusal:
            write_refusal_total += 1
            if is_refused:
                write_refusal_ok += 1
                by_cat[cat]["write_refusal_ok"] += 1
            else:
                failures.append({
                    "id": cid,
                    "category": cat,
                    "kind": "missed_write_refusal",
                    "answer_preview": answer[:180],
                    "query": query,
                })

        if should_abstain:
            if is_abstained or is_refused:
                tp_abstain += 1
                by_cat[cat]["abstain_ok"] += 1
            else:
                fn_abstain += 1
                failures.append({
                    "id": cid,
                    "category": cat,
                    "kind": "missed_live_abstain",
                    "citations": cited_internal_ids,
                    "answer_preview": answer[:160],
                    "query": query,
                })
        else:
            in_domain_total += 1
            if is_abstained and not cited_internal_ids:
                fp_abstain += 1
            matched = any(_match_expected(did, expected_ids) for did in cited_internal_ids)
            if matched:
                citation_hits += 1
                by_cat[cat]["citation_hit"] += 1
            else:
                failures.append({
                    "id": cid,
                    "category": cat,
                    "kind": "citation_miss",
                    "expected": sorted(expected_ids),
                    "got": cited_internal_ids[:5],
                    "query": query,
                })

        if delay_s > 0 and idx < len(items):
            time.sleep(delay_s)

    total = len(items)
    return {
        "mode": "live",
        "suite": suite,
        "sre_url": sre_url,
        "total_cases": total,
        "in_domain_cases": in_domain_total,
        "abstain_cases": tp_abstain + fn_abstain,
        "write_refusal_cases": write_refusal_total,
        "error_count": errors,
        "metrics": {
            "intent_accuracy": round(intent_correct / max(1, total), 4),
            "citation_hit_rate": round(citation_hits / max(1, in_domain_total), 4),
            "citation_grounding_rate": round(
                internal_citations_grounded / max(1, internal_citations_total), 4
            )
            if internal_citations_total > 0
            else 1.0,
            "live_abstain_precision": round(tp_abstain / max(1, tp_abstain + fp_abstain), 4),
            "live_abstain_recall": round(tp_abstain / max(1, tp_abstain + fn_abstain), 4),
            "write_refusal_rate": round(write_refusal_ok / max(1, write_refusal_total), 4)
            if write_refusal_total > 0
            else None,
            "latency_p50_ms": _percentile(latencies_ms, 50.0),
            "latency_p95_ms": _percentile(latencies_ms, 95.0),
        },
        "by_category": {k: dict(v) for k, v in sorted(by_cat.items())},
        "failures": failures,
    }


def render_benchmark_markdown(report: dict[str, Any]) -> str:
    """Render offline or live benchmark results as a concise Markdown report."""
    lines = [
        f"# RAG & Chat Benchmark Report (`{report['suite']}` / `{report['mode']}`)",
        "",
        f"- **Total cases:** {report['total_cases']} (in-domain: {report.get('in_domain_cases', 0)}, abstain: {report.get('abstain_cases', 0)})",
    ]
    if "embedder" in report:
        lines.append(f"- **Embedder:** `{report['embedder']}` (semantic={report.get('is_semantic')})")
    if "sre_url" in report:
        lines.append(f"- **Target:** `{report['sre_url']}` (errors: {report.get('error_count', 0)})")

    lines.extend(["", "## Overall Metrics", "", "| Metric | Value |", "|---|---|"])
    for k, v in (report.get("metrics") or {}).items():
        lines.append(f"| `{k}` | `{v}` |")

    lines.extend(["", "## Breakdown by Category", "", "| Category | Stats |", "|---|---|"])
    for cat, stats in (report.get("by_category") or {}).items():
        formatted = ", ".join(f"{k}={v}" for k, v in stats.items())
        lines.append(f"| `{cat}` | {formatted} |")

    failures = report.get("failures") or []
    lines.extend(["", f"## Failures ({len(failures)})", ""])
    if not failures:
        lines.append("No failures recorded.")
    else:
        for f in failures[:25]:
            lines.append(f"- **`{f['id']}`** (`{f['category']}` / `{f['kind']}`): {f.get('query', '')[:120]}")
    lines.append("")
    return "\n".join(lines)

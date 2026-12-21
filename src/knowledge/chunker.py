"""Markdown runbook parser producing deterministic RunbookChunkV1 records."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path
from typing import Any

import yaml

from contracts.v1 import RunbookChunkV1

_FRONTMATTER_RE = re.compile(r"^---\s*\r?\n(.*?)\r?\n---\s*\r?\n?(.*)$", re.DOTALL)
_HEADING_RE = re.compile(r"^##\s+(.+)$", re.MULTILINE)


def _split_frontmatter(text: str) -> tuple[dict[str, Any], str]:
    match = _FRONTMATTER_RE.match(text.lstrip("\ufeff"))
    if not match:
        return {}, text
    meta = yaml.safe_load(match.group(1)) or {}
    if not isinstance(meta, dict):
        meta = {}
    return meta, match.group(2)


def parse_runbook_markdown(path: Path) -> list[RunbookChunkV1]:
    """Parse a Markdown runbook with YAML frontmatter into heading-scoped chunks."""
    raw = path.read_text(encoding="utf-8")
    meta, body = _split_frontmatter(raw)

    doc_id = str(meta.get("doc_id") or meta.get("id") or path.stem)
    title = str(meta.get("title") or path.stem)
    asset_types = [str(x).upper() for x in (meta.get("asset_types") or [])]
    services = [str(x) for x in (meta.get("services") or [])]
    env = str(meta.get("env") or "prod")
    valid_from = str(meta["valid_from"]) if meta.get("valid_from") else None
    valid_to = str(meta["valid_to"]) if meta.get("valid_to") else None
    source_uri = str(meta["source_uri"]) if meta.get("source_uri") else None

    matches = list(_HEADING_RE.finditer(body))
    sections: list[tuple[str, str]] = []
    if not matches:
        content = body.strip()
        if content:
            sections.append(("Overview", content))
    else:
        for i, m in enumerate(matches):
            sec_title = m.group(1).strip()
            start = m.end()
            end = matches[i + 1].start() if i + 1 < len(matches) else len(body)
            content = body[start:end].strip()
            if content:
                sections.append((sec_title, content))

    chunks: list[RunbookChunkV1] = []
    for sec_title, content in sections:
        digest = hashlib.sha256(f"{doc_id}|{sec_title}|{content}".encode("utf-8")).hexdigest()
        chunk_id = f"{doc_id}:{digest[:12]}"
        chunks.append(
            RunbookChunkV1(
                doc_id=doc_id,
                chunk_id=chunk_id,
                title=title,
                section=sec_title,
                asset_types=asset_types,
                services=services,
                env=env,
                valid_from=valid_from,
                valid_to=valid_to,
                source_uri=source_uri,
                text=content,
                content_sha256=digest,
            )
        )
    return chunks

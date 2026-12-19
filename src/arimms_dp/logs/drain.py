from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path

from drain3 import TemplateMiner
from drain3.masking import MaskingInstruction
from drain3.template_miner_config import TemplateMinerConfig


@dataclass(frozen=True)
class MinedTemplate:
    template_id: str
    pattern: str


_WS_RE = re.compile(r"\s+")


def extract_log_message(body: str) -> str:
    """Extract msg/message text from JSON log lines, or return raw body."""
    s = body.strip()
    if s.startswith("{") and s.endswith("}"):
        try:
            parsed = json.loads(s)
            if isinstance(parsed, dict):
                for key in ("msg", "message", "error"):
                    val = parsed.get(key)
                    if isinstance(val, str) and val:
                        return val
        except Exception:
            pass
    return s


def template_id_from_pattern(pattern: str) -> str:
    """Invariant template ID = sha256(normalized_pattern)[:12] (never sequential T1, T2...)."""
    norm = _WS_RE.sub(" ", pattern.strip())
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:12]


def load_drain_config(ini_path: Path | None = None) -> TemplateMinerConfig:
    """Load Drain3 config from definitions/logs/drain3.ini when present, else use defaults."""
    cfg = TemplateMinerConfig()
    if ini_path is not None and ini_path.is_file():
        cfg.load(str(ini_path))
        return cfg

    cfg.drain_sim_th = 0.4
    cfg.drain_depth = 4
    cfg.drain_max_children = 100
    cfg.masking_instructions = [
        MaskingInstruction(r"https?://[A-Za-z0-9._-]+(?::\d+)?", "URL_HOST"),
        MaskingInstruction(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b", "UUID"),
        MaskingInstruction(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b", "IP"),
        MaskingInstruction(r"\b0x[0-9a-fA-F]+\b", "HEX"),
        MaskingInstruction(r"\b\d+(?:\.\d+)?\b", "NUM"),
    ]
    return cfg


def build_drain_miner(
    sim_th: float = 0.4,
    depth: int = 4,
    ini_path: Path | None = None,
) -> TemplateMiner:
    cfg = load_drain_config(ini_path=ini_path)
    if ini_path is None:
        cfg.drain_sim_th = sim_th
        cfg.drain_depth = depth
    return TemplateMiner(config=cfg)


def mine_templates_invariant(
    messages: list[str],
    sim_th: float = 0.4,
    depth: int = 4,
) -> list[MinedTemplate]:
    """Cluster log messages deterministically and return invariant sha256_12 template IDs.

    Pass 1 pre-masks and feeds sorted unique strings into Drain3 so arrival order cannot
    perturb the prefix tree. Pass 2 matches each message and hashes the normalized pattern.
    """
    if not messages:
        return []

    miner = build_drain_miner(sim_th=sim_th, depth=depth)
    raw_texts = [extract_log_message(m) for m in messages]
    masked_texts = [miner.masker.mask(t) for t in raw_texts]

    # Sort unique masked texts so tree formation is 100% invariant to log arrival order.
    for uniq in sorted(set(masked_texts)):
        miner.add_log_message(uniq)

    out: list[MinedTemplate] = []
    for raw_t, masked_t in zip(raw_texts, masked_texts):
        cluster = miner.match(raw_t, full_search_strategy="fallback")
        if cluster is None:
            pattern = _WS_RE.sub(" ", masked_t.strip())
        else:
            pattern = _WS_RE.sub(" ", cluster.get_template().strip())
        out.append(MinedTemplate(template_id=template_id_from_pattern(pattern), pattern=pattern))
    return out

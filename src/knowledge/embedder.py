"""Deterministic zero-GPU hybrid (dense + sparse BM25-weighted) embedder for Qdrant."""

from __future__ import annotations

import hashlib
import math
import re
from collections import Counter
from typing import Protocol

_TOKEN_RE = re.compile(r"[a-z0-9_.:/-]+")
_STOPWORDS = frozenset({
    "a", "an", "and", "are", "as", "at", "be", "by", "for", "from", "has", "in",
    "is", "it", "of", "on", "or", "that", "the", "this", "to", "with", "if",
})


class HybridEmbedder(Protocol):
    """Produces paired dense and sparse vector representations for hybrid search."""

    dim: int

    def embed(self, text: str) -> tuple[list[float], list[int], list[float]]: ...


def tokenize(text: str) -> list[str]:
    """Extract normalized domain tokens excluding trivial English stopwords."""
    raw = _TOKEN_RE.findall(text.lower())
    return [t for t in raw if len(t) > 1 and t not in _STOPWORDS]


class LocalHybridEmbedder:
    """Fast deterministic hybrid embedder requiring zero GPU or external API calls.

    Combines signed random projection over word + character-trigram hashes (dense,
    L2-normalized) with sublinear TF-weighted hashed sparse indices (paired with
    Qdrant server-side IDF modifier for BM25-like lexical scoring).
    """

    def __init__(self, dim: int = 256, sparse_buckets: int = 65_536) -> None:
        self.dim = dim
        self.sparse_buckets = sparse_buckets

    def embed(self, text: str) -> tuple[list[float], list[int], list[float]]:
        """Encode ``text`` into ``(dense, sparse_indices, sparse_values)``."""
        tokens = tokenize(text)
        dense = [0.0] * self.dim
        sparse_counts: Counter[int] = Counter()

        for tok in tokens:
            h = int.from_bytes(hashlib.blake2b(tok.encode("utf-8"), digest_size=8).digest(), "big")
            bucket = h % self.dim
            sign = 1.0 if ((h >> 16) & 1) == 0 else -1.0
            dense[bucket] += sign * 2.0
            sparse_counts[h % self.sparse_buckets] += 1

            # Character trigrams improve robustness to hyphenation/morphological variants.
            if len(tok) >= 4:
                for i in range(len(tok) - 2):
                    tri = tok[i : i + 3]
                    th = int.from_bytes(
                        hashlib.blake2b(tri.encode("utf-8"), digest_size=8).digest(), "big"
                    )
                    tb = th % self.dim
                    ts = 1.0 if ((th >> 16) & 1) == 0 else -1.0
                    dense[tb] += ts * 0.5

        norm = math.sqrt(sum(v * v for v in dense))
        if norm > 0.0:
            dense = [v / norm for v in dense]

        indices = sorted(sparse_counts.keys())
        values = [1.0 + math.log(sparse_counts[idx]) for idx in indices]
        return dense, indices, values

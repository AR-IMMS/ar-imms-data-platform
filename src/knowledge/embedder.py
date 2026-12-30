"""Pluggable hybrid (dense + sparse BM25-weighted) embedders for Qdrant."""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
from collections import Counter
from typing import Any, Protocol
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener, urlopen

from contracts.v1 import EmbedderConfigV1

logger = logging.getLogger(__name__)
_STDLIB_URLOPEN = urlopen


class _NoRedirectHandler(HTTPRedirectHandler):
    """Local redirect blocker (kept inside ``knowledge`` to honor import-linter boundaries)."""

    def redirect_request(
        self,
        req: Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> Request | None:
        raise HTTPError(req.full_url, code, f"Redirect blocked: {msg}", headers, fp)

_TOKEN_RE = re.compile(r"[a-z0-9_.:/-]+")
_STOPWORDS = frozenset({
    "a", "an", "and", "are", "as", "at", "be", "by", "for", "from", "has", "in",
    "is", "it", "of", "on", "or", "that", "the", "this", "to", "with", "if",
})


class HybridEmbedder(Protocol):
    """Produces paired dense and sparse vector representations for hybrid search."""

    provider_name: str
    model_name: str
    is_semantic: bool
    dim: int

    def embed(self, text: str) -> tuple[list[float], list[int], list[float]]: ...

    def embed_batch(self, texts: list[str]) -> list[tuple[list[float], list[int], list[float]]]: ...


def tokenize(text: str) -> list[str]:
    """Extract normalized domain tokens excluding trivial English stopwords."""
    raw = _TOKEN_RE.findall(text.lower())
    return [t for t in raw if len(t) > 1 and t not in _STOPWORDS]


def compute_sparse_vector(text: str, sparse_buckets: int = 65_536) -> tuple[list[int], list[float]]:
    """Compute sublinear TF-weighted hashed sparse vector for Qdrant IDF modifier."""
    counts: Counter[int] = Counter()
    for tok in tokenize(text):
        h = int.from_bytes(hashlib.blake2b(tok.encode("utf-8"), digest_size=8).digest(), "big")
        counts[h % sparse_buckets] += 1
    indices = sorted(counts.keys())
    values = [1.0 + math.log(counts[idx]) for idx in indices]
    return indices, values


class LocalHybridEmbedder:
    """Zero-dependency deterministic hash embedder (used as fallback or offline tests)."""

    provider_name = "local_hash"
    model_name = "blake2b-rp-256"
    is_semantic = False

    def __init__(self, dim: int = 256, sparse_buckets: int = 65_536) -> None:
        self.dim = dim
        self.sparse_buckets = sparse_buckets

    def embed(self, text: str) -> tuple[list[float], list[int], list[float]]:
        tokens = tokenize(text)
        dense = [0.0] * self.dim
        for tok in tokens:
            h = int.from_bytes(hashlib.blake2b(tok.encode("utf-8"), digest_size=8).digest(), "big")
            bucket = h % self.dim
            sign = 1.0 if ((h >> 16) & 1) == 0 else -1.0
            dense[bucket] += sign * 2.0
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
        indices, values = compute_sparse_vector(text, self.sparse_buckets)
        return dense, indices, values

    def embed_batch(self, texts: list[str]) -> list[tuple[list[float], list[int], list[float]]]:
        return [self.embed(t) for t in texts]


class FastEmbedLocalProvider:
    """Local CPU ONNX semantic embedder via ``fastembed`` paired with BM25 sparse vectors."""

    provider_name = "fastembed_local"
    is_semantic = True

    def __init__(
        self,
        model_name: str = "BAAI/bge-small-en-v1.5",
        *,
        sparse_buckets: int = 65_536,
        backend: Any | None = None,
    ) -> None:
        self.model_name = model_name
        self.sparse_buckets = sparse_buckets
        if backend is None:
            from fastembed import TextEmbedding  # optional dependency

            backend = TextEmbedding(model_name=model_name)
        self._backend = backend
        probe = list(self._backend.embed(["dimension probe"]))[0]
        self.dim = len(probe)

    def embed(self, text: str) -> tuple[list[float], list[int], list[float]]:
        vec = list(self._backend.embed([text]))[0]
        dense = [float(x) for x in vec]
        sp_idx, sp_val = compute_sparse_vector(text, self.sparse_buckets)
        return dense, sp_idx, sp_val

    def embed_batch(self, texts: list[str]) -> list[tuple[list[float], list[int], list[float]]]:
        if not texts:
            return []
        vecs = list(self._backend.embed(texts))
        out: list[tuple[list[float], list[int], list[float]]] = []
        for text, vec in zip(texts, vecs, strict=True):
            sp_idx, sp_val = compute_sparse_vector(text, self.sparse_buckets)
            out.append(([float(x) for x in vec], sp_idx, sp_val))
        return out


class OpenAIEmbedderProvider:
    """OpenAI-compatible ``/embeddings`` adapter paired with local BM25 sparse vectors."""

    provider_name = "openai_api"
    is_semantic = True

    def __init__(
        self,
        *,
        base_url: str = "https://api.openai.com/v1",
        api_key: str | None = None,
        model_name: str = "text-embedding-3-small",
        dim: int = 1536,
        sparse_buckets: int = 65_536,
        timeout_s: float = 20.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._api_key = (api_key or "").strip() or None
        self.model_name = model_name
        self.dim = dim
        self.sparse_buckets = sparse_buckets
        self.timeout_s = timeout_s

    def _endpoint(self) -> str:
        return self.base_url if self.base_url.endswith("/embeddings") else f"{self.base_url}/embeddings"

    def embed_batch(self, texts: list[str]) -> list[tuple[list[float], list[int], list[float]]]:
        if not texts:
            return []
        headers = {"Content-Type": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        req = Request(
            self._endpoint(),
            data=json.dumps({"model": self.model_name, "input": texts}).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            open_fn = (
                build_opener(_NoRedirectHandler()).open if urlopen is _STDLIB_URLOPEN else urlopen
            )
            with open_fn(req, timeout=self.timeout_s) as resp:  # noqa: S310
                data = json.loads(resp.read().decode("utf-8"))
        except HTTPError as exc:
            exc.close()
            raise RuntimeError(f"openai_api embeddings HTTP {exc.code}") from None
        except URLError as exc:
            raise RuntimeError(f"openai_api embeddings error: {type(exc.reason).__name__}") from None

        rows = sorted(data.get("data") or [], key=lambda item: int(item.get("index", 0)))
        if len(rows) != len(texts):
            raise RuntimeError("openai_api returned mismatched embedding count")
        self.dim = len(rows[0].get("embedding") or []) or self.dim
        out: list[tuple[list[float], list[int], list[float]]] = []
        for text, row in zip(texts, rows, strict=True):
            dense = [float(x) for x in row.get("embedding") or []]
            sp_idx, sp_val = compute_sparse_vector(text, self.sparse_buckets)
            out.append((dense, sp_idx, sp_val))
        return out

    def embed(self, text: str) -> tuple[list[float], list[int], list[float]]:
        return self.embed_batch([text])[0]


class GeminiEmbedderProvider:
    """Gemini ``embedContent`` adapter using header-based ``x-goog-api-key`` auth."""

    provider_name = "gemini_api"
    is_semantic = True

    def __init__(
        self,
        *,
        api_key: str,
        model_name: str = "gemini-embedding-001",
        base_url: str = "https://generativelanguage.googleapis.com",
        dim: int | None = None,
        sparse_buckets: int = 65_536,
        timeout_s: float = 20.0,
    ) -> None:
        if not api_key or not api_key.strip():
            raise ValueError("api_key is required for GeminiEmbedderProvider")
        self._api_key = api_key.strip()
        self.model_name = model_name
        self.base_url = base_url.rstrip("/")
        self.dim = dim if dim is not None else (3072 if model_name == "gemini-embedding-001" else 768)
        self.sparse_buckets = sparse_buckets
        self.timeout_s = timeout_s

    def embed(self, text: str) -> tuple[list[float], list[int], list[float]]:
        url = f"{self.base_url}/v1beta/models/{self.model_name}:embedContent"
        req = Request(
            url,
            data=json.dumps({"content": {"parts": [{"text": text}]}}).encode("utf-8"),
            headers={"Content-Type": "application/json", "x-goog-api-key": self._api_key},
            method="POST",
        )
        try:
            open_fn = (
                build_opener(_NoRedirectHandler()).open if urlopen is _STDLIB_URLOPEN else urlopen
            )
            with open_fn(req, timeout=self.timeout_s) as resp:  # noqa: S310
                data = json.loads(resp.read().decode("utf-8"))
        except HTTPError as exc:
            exc.close()
            raise RuntimeError(f"gemini_api embeddings HTTP {exc.code}") from None
        except URLError as exc:
            raise RuntimeError(f"gemini_api embeddings error: {type(exc.reason).__name__}") from None

        values = (data.get("embedding") or {}).get("values") or []
        dense = [float(x) for x in values]
        if dense:
            self.dim = len(dense)
        sp_idx, sp_val = compute_sparse_vector(text, self.sparse_buckets)
        return dense, sp_idx, sp_val

    def embed_batch(self, texts: list[str]) -> list[tuple[list[float], list[int], list[float]]]:
        return [self.embed(t) for t in texts]


def create_embedder(
    config: EmbedderConfigV1,
    *,
    allow_hash_fallback: bool | None = None,
) -> HybridEmbedder:
    """Instantiate a configured ``HybridEmbedder`` with optional fail-closed guard."""
    if allow_hash_fallback is None:
        raw_fb = os.environ.get("EMBEDDER_ALLOW_HASH_FALLBACK", "true").strip().lower()
        if raw_fb in {"1", "true", "yes"}:
            allow_hash_fallback = True
        elif raw_fb in {"0", "false", "no"}:
            allow_hash_fallback = False
        else:
            raise ValueError(
                f"Invalid EMBEDDER_ALLOW_HASH_FALLBACK value: {raw_fb!r} "
                "(expected true/false/1/0/yes/no)"
            )
    if config.provider == "local_hash":
        return LocalHybridEmbedder(sparse_buckets=config.sparse_buckets)
    if config.provider == "fastembed_local":
        try:
            return FastEmbedLocalProvider(
                model_name=config.model_name,
                sparse_buckets=config.sparse_buckets,
            )
        except Exception as exc:
            if not allow_hash_fallback:
                raise RuntimeError(
                    f"fastembed_local unavailable and EMBEDDER_ALLOW_HASH_FALLBACK=false: "
                    f"{type(exc).__name__}: {exc}"
                ) from exc
            logger.warning(
                "fastembed_local unavailable (%s: %s); falling back to LocalHybridEmbedder",
                type(exc).__name__,
                exc,
            )
            return LocalHybridEmbedder(sparse_buckets=config.sparse_buckets)
    if config.provider == "openai_api":
        try:
            return OpenAIEmbedderProvider(
                base_url=config.api_base_url or "https://api.openai.com/v1",
                api_key=config.api_key,
                model_name=config.model_name,
                sparse_buckets=config.sparse_buckets,
                timeout_s=config.timeout_s,
            )
        except Exception as exc:
            if not allow_hash_fallback:
                raise
            logger.warning(
                "openai_api embedder init failed (%s: %s); falling back to LocalHybridEmbedder",
                type(exc).__name__,
                exc,
            )
            return LocalHybridEmbedder(sparse_buckets=config.sparse_buckets)
    if config.provider == "gemini_api":
        try:
            return GeminiEmbedderProvider(
                api_key=config.api_key or "",
                model_name=config.model_name,
                base_url=config.api_base_url or "https://generativelanguage.googleapis.com",
                sparse_buckets=config.sparse_buckets,
                timeout_s=config.timeout_s,
            )
        except Exception as exc:
            if not allow_hash_fallback:
                raise
            logger.warning(
                "gemini_api embedder init failed (%s: %s); falling back to LocalHybridEmbedder",
                type(exc).__name__,
                exc,
            )
            return LocalHybridEmbedder(sparse_buckets=config.sparse_buckets)
    raise ValueError(f"Unsupported embedder provider: {config.provider}")


def create_embedder_from_env() -> HybridEmbedder:
    """Build an embedder from ``EMBEDDER_*`` env vars (defaults to ``fastembed_local``)."""
    raw_provider = os.environ.get("EMBEDDER_PROVIDER", "fastembed_local").strip().lower()
    default_models = {
        "fastembed_local": "BAAI/bge-small-en-v1.5",
        "openai_api": "text-embedding-3-small",
        "gemini_api": "gemini-embedding-001",
        "local_hash": "blake2b-rp-256",
    }
    model = os.environ.get("EMBEDDER_MODEL", "").strip() or default_models.get(
        raw_provider, "BAAI/bge-small-en-v1.5"
    )
    return create_embedder(
        EmbedderConfigV1(
            provider=raw_provider,  # type: ignore[arg-type]
            model_name=model,
            api_base_url=os.environ.get("EMBEDDER_BASE_URL", "").strip() or None,
            api_key=(
                os.environ.get("EMBEDDER_API_KEY", "").strip()
                or os.environ.get("GEMINI_API_KEY", "").strip()
                or None
            ),
        )
    )

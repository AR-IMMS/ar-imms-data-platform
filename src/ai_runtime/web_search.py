"""Pluggable read-only Web Search provider adapter for AI SRE Copilot.

Configured via ``WEB_SEARCH_PROVIDER``:
- ``duckduckgo`` / ``ddg`` (default): free HTML search, no API key required.
- ``tavily``: Tavily Search API (requires ``TAVILY_API_KEY``).
- ``searxng``: self-hosted SearXNG JSON API (requires ``SEARXNG_BASE_URL``).
- ``gemini_search`` / ``gemini`` / ``google_search``: Gemini built-in Google
  Search grounding (requires ``GEMINI_API_KEY``; optional
  ``GEMINI_SEARCH_MODEL``, ``GEMINI_MODEL``, ``GEMINI_BASE_URL``).
- ``none`` / ``disabled`` / ``off``: disables web search completely.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections.abc import Callable
from html.parser import HTMLParser
from typing import Any, Protocol
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, unquote, urlencode, urlparse
from urllib.request import Request, urlopen

from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

_DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (compatible; AR-IMMS-SRE-Copilot/1.0; +https://github.com/AR-IMMS)"
)
_STDLIB_URLOPEN = urlopen


class WebSearchResult(BaseModel):
    """Normalized read-only web search hit with a validated HTTP(S) URL."""

    title: str = Field(..., min_length=1)
    url: str = Field(..., min_length=1)
    snippet: str = Field(default="")
    domain: str = Field(default="")
    provider: str = Field(default="")


class WebSearchProviderPort(Protocol):
    """Port implemented by all pluggable web search adapters."""

    @property
    def provider_name(self) -> str: ...

    def search(self, query: str, *, max_results: int = 5) -> list[WebSearchResult]: ...


def _extract_domain(url: str) -> str:
    try:
        host = (urlparse(url).hostname or "").lower()
        return host[4:] if host.startswith("www.") else host
    except ValueError:
        return ""


def _clean_http_url(raw_url: str | None) -> str | None:
    """Validate HTTP(S) URLs and unwrap DuckDuckGo ``/l/?uddg=...`` redirects."""
    if not raw_url:
        return None
    candidate = raw_url.strip()
    if not candidate:
        return None

    if candidate.startswith("//"):
        candidate = f"https:{candidate}"

    try:
        parsed = urlparse(candidate)
    except ValueError:
        return None

    host = (parsed.hostname or "").lower()
    if host.endswith("duckduckgo.com") and parsed.path.startswith("/l/"):
        uddg_values = parse_qs(parsed.query).get("uddg")
        if uddg_values:
            unwrapped = unquote(uddg_values[0]).strip()
            return _clean_http_url(unwrapped)
        return None

    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
        return None
    return candidate


class _DuckDuckGoHtmlParser(HTMLParser):
    """Minimal stdlib HTML parser for DuckDuckGo ``/html/`` search results."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.items: list[dict[str, str]] = []
        self._in_title_anchor = False
        self._in_snippet = False
        self._current_href = ""
        self._current_title: list[str] = []
        self._current_snippet: list[str] = []

    def _has_class(self, attrs: list[tuple[str, str | None]], cls: str) -> bool:
        for name, value in attrs:
            if name == "class" and value:
                if cls in value.split():
                    return True
        return False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "a" and self._has_class(attrs, "result__a"):
            self._in_title_anchor = True
            self._current_title = []
            self._current_href = ""
            for name, value in attrs:
                if name == "href" and value:
                    self._current_href = value
                    break
        elif tag in {"a", "div", "span"} and self._has_class(attrs, "result__snippet"):
            self._in_snippet = True
            self._current_snippet = []

    def handle_endtag(self, tag: str) -> None:
        if tag == "a" and self._in_title_anchor:
            self._in_title_anchor = False
            title = " ".join("".join(self._current_title).split())
            url = _clean_http_url(self._current_href)
            if title and url:
                self.items.append({"title": title, "url": url, "snippet": ""})
        elif tag in {"a", "div", "span"} and self._in_snippet:
            self._in_snippet = False
            snippet = " ".join("".join(self._current_snippet).split())
            if snippet and self.items and not self.items[-1]["snippet"]:
                self.items[-1]["snippet"] = snippet

    def handle_data(self, data: str) -> None:
        if self._in_title_anchor:
            self._current_title.append(data)
        elif self._in_snippet:
            self._current_snippet.append(data)


def parse_duckduckgo_html(html_text: str, *, max_results: int = 5) -> list[WebSearchResult]:
    """Parse DuckDuckGo HTML markup into validated ``WebSearchResult`` objects."""
    parser = _DuckDuckGoHtmlParser()
    parser.feed(html_text)
    parser.close()

    results: list[WebSearchResult] = []
    seen_urls: set[str] = set()
    limit = max(1, min(10, int(max_results)))
    for raw in parser.items:
        url = raw["url"]
        if url in seen_urls:
            continue
        seen_urls.add(url)
        results.append(
            WebSearchResult(
                title=raw["title"][:240],
                url=url,
                snippet=raw["snippet"][:400],
                domain=_extract_domain(url),
                provider="duckduckgo",
            )
        )
        if len(results) >= limit:
            break
    return results


_DDG_CHALLENGE_MARKERS = (
    "anomaly-modal",
    "please complete the following challenge",
    "are you a human",
    "captcha",
    "bots use duckduckgo",
)


def _is_ddg_challenge(html_text: str) -> bool:
    lower = html_text.lower()
    return any(marker in lower for marker in _DDG_CHALLENGE_MARKERS)


class DuckDuckGoWebSearchProvider:
    """Zero-API-key web search provider backed by DuckDuckGo HTML endpoint."""

    provider_name = "duckduckgo"

    def __init__(self, *, timeout_s: float = 8.0) -> None:
        self.timeout_s = timeout_s

    def search(self, query: str, *, max_results: int = 5) -> list[WebSearchResult]:
        cleaned = query.strip()
        if not cleaned:
            return []
        body = urlencode({"q": cleaned}).encode("utf-8")
        req = Request(
            "https://html.duckduckgo.com/html/",
            data=body,
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "User-Agent": _DEFAULT_USER_AGENT,
                "Accept": "text/html",
            },
            method="POST",
        )
        try:
            with urlopen(req, timeout=self.timeout_s) as resp:  # noqa: S310
                status = getattr(resp, "status", 200)
                if status in {403, 429}:
                    raise RuntimeError(f"DuckDuckGo rate-limited (HTTP {status})")
                html_text = resp.read(512_000).decode("utf-8", errors="replace")
        except HTTPError as exc:
            exc.close()
            if exc.code in {403, 429}:
                raise RuntimeError(f"DuckDuckGo rate-limited (HTTP {exc.code})") from None
            raise RuntimeError(f"DuckDuckGo search failed: HTTPError: {exc.code}") from None
        except (URLError, TimeoutError) as exc:
            raise RuntimeError(f"DuckDuckGo search failed: {type(exc).__name__}: {exc}") from None
        if _is_ddg_challenge(html_text):
            raise RuntimeError("DuckDuckGo CAPTCHA or challenge detected")
        return parse_duckduckgo_html(html_text, max_results=max_results)


class TavilyWebSearchProvider:
    """Tavily Search API adapter (requires ``TAVILY_API_KEY``)."""

    provider_name = "tavily"

    def __init__(self, api_key: str, *, timeout_s: float = 8.0) -> None:
        self.api_key = api_key.strip()
        self.timeout_s = timeout_s

    def search(self, query: str, *, max_results: int = 5) -> list[WebSearchResult]:
        cleaned = query.strip()
        if not cleaned:
            return []
        limit = max(1, min(10, int(max_results)))
        payload = json.dumps(
            {
                "api_key": self.api_key,
                "query": cleaned,
                "max_results": limit,
                "search_depth": "basic",
            }
        ).encode("utf-8")
        req = Request(
            "https://api.tavily.com/search",
            data=payload,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "User-Agent": _DEFAULT_USER_AGENT,
            },
            method="POST",
        )
        try:
            with urlopen(req, timeout=self.timeout_s) as resp:  # noqa: S310
                data: Any = json.loads(resp.read(512_000).decode("utf-8", errors="replace"))
        except (HTTPError, URLError, TimeoutError) as exc:
            raise RuntimeError(f"Tavily search failed: {type(exc).__name__}: {exc}") from None

        raw_results = data.get("results") if isinstance(data, dict) else None
        if not isinstance(raw_results, list):
            return []
        out: list[WebSearchResult] = []
        seen: set[str] = set()
        for item in raw_results:
            if not isinstance(item, dict):
                continue
            url = _clean_http_url(str(item.get("url") or ""))
            title = str(item.get("title") or "").strip()
            if not url or not title or url in seen:
                continue
            seen.add(url)
            out.append(
                WebSearchResult(
                    title=title[:240],
                    url=url,
                    snippet=str(item.get("content") or "").strip()[:400],
                    domain=_extract_domain(url),
                    provider="tavily",
                )
            )
            if len(out) >= limit:
                break
        return out


class SearxngWebSearchProvider:
    """Self-hosted SearXNG JSON API adapter (requires ``SEARXNG_BASE_URL``)."""

    provider_name = "searxng"

    def __init__(self, base_url: str, *, timeout_s: float = 8.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_s = timeout_s

    def search(self, query: str, *, max_results: int = 5) -> list[WebSearchResult]:
        cleaned = query.strip()
        if not cleaned:
            return []
        limit = max(1, min(10, int(max_results)))
        qs = urlencode({"q": cleaned, "format": "json"})
        url = f"{self.base_url}/search?{qs}"
        req = Request(
            url,
            headers={
                "Accept": "application/json",
                "User-Agent": _DEFAULT_USER_AGENT,
            },
            method="GET",
        )
        try:
            with urlopen(req, timeout=self.timeout_s) as resp:  # noqa: S310
                data: Any = json.loads(resp.read(512_000).decode("utf-8", errors="replace"))
        except (HTTPError, URLError, TimeoutError) as exc:
            raise RuntimeError(f"SearXNG search failed: {type(exc).__name__}: {exc}") from None

        raw_results = data.get("results") if isinstance(data, dict) else None
        if not isinstance(raw_results, list):
            return []
        out: list[WebSearchResult] = []
        seen: set[str] = set()
        for item in raw_results:
            if not isinstance(item, dict):
                continue
            hit_url = _clean_http_url(str(item.get("url") or ""))
            title = str(item.get("title") or "").strip()
            if not hit_url or not title or hit_url in seen:
                continue
            seen.add(hit_url)
            out.append(
                WebSearchResult(
                    title=title[:240],
                    url=hit_url,
                    snippet=str(item.get("content") or "").strip()[:400],
                    domain=_extract_domain(hit_url),
                    provider="searxng",
                )
            )
            if len(out) >= limit:
                break
        return out


def parse_gemini_grounding_results(data: Any, *, max_results: int = 5) -> list[WebSearchResult]:
    """Extract normalized ``WebSearchResult`` items from Gemini grounding metadata."""
    if not isinstance(data, dict):
        return []
    candidates = data.get("candidates")
    if not isinstance(candidates, list) or not candidates or not isinstance(candidates[0], dict):
        return []
    candidate = candidates[0]
    grounding = candidate.get("groundingMetadata")
    if not isinstance(grounding, dict):
        return []

    raw_chunks = grounding.get("groundingChunks")
    if not isinstance(raw_chunks, list) or not raw_chunks:
        return []

    fallback_text = ""
    content = candidate.get("content")
    if isinstance(content, dict) and isinstance(content.get("parts"), list):
        fallback_text = " ".join(
            str(part.get("text") or "").strip()
            for part in content["parts"]
            if isinstance(part, dict) and part.get("text")
        ).strip()

    snippets_by_idx: dict[int, list[str]] = {}
    raw_supports = grounding.get("groundingSupports")
    if isinstance(raw_supports, list):
        for support in raw_supports:
            if not isinstance(support, dict):
                continue
            seg = support.get("segment")
            text = str(seg.get("text") or "").strip() if isinstance(seg, dict) else ""
            indices = support.get("groundingChunkIndices")
            if not text or not isinstance(indices, list):
                continue
            for idx in indices:
                if isinstance(idx, int) and not isinstance(idx, bool):
                    snippets_by_idx.setdefault(idx, []).append(text)

    limit = max(1, min(10, int(max_results)))
    out: list[WebSearchResult] = []
    seen: set[str] = set()
    for idx, chunk in enumerate(raw_chunks):
        if not isinstance(chunk, dict):
            continue
        web = chunk.get("web")
        if not isinstance(web, dict):
            continue
        hit_url = _clean_http_url(str(web.get("uri") or ""))
        if not hit_url or hit_url in seen:
            continue
        raw_title = str(web.get("title") or "").strip()
        title = raw_title[:240] if raw_title else (_extract_domain(hit_url) or hit_url[:240])
        domain = _extract_domain(hit_url)
        if (
            domain == "vertexaisearch.cloud.google.com"
            and "." in raw_title
            and " " not in raw_title
            and "/" not in raw_title
        ):
            clean_title_host = raw_title.lower().strip(".")
            domain = (
                clean_title_host[4:]
                if clean_title_host.startswith("www.")
                else clean_title_host
            )
        snippet_parts = snippets_by_idx.get(idx) or []
        snippet = (" ".join(snippet_parts) if snippet_parts else fallback_text).strip()[:400]
        seen.add(hit_url)
        out.append(
            WebSearchResult(
                title=title,
                url=hit_url,
                snippet=snippet,
                domain=domain,
                provider="gemini_search",
            )
        )
        if len(out) >= limit:
            break
    return out


class GeminiGroundingWebSearchProvider:
    """Gemini built-in Google Search grounding adapter (reuses ``GEMINI_API_KEY``)."""

    provider_name = "gemini_search"

    def __init__(
        self,
        api_key: str,
        *,
        model: str = "gemini-2.5-flash",
        base_url: str = "https://generativelanguage.googleapis.com/v1beta",
        timeout_s: float = 15.0,
    ) -> None:
        self._api_key = api_key
        self.model = model.strip() or "gemini-2.5-flash"
        self.base_url = base_url.rstrip("/")
        self.timeout_s = timeout_s

    def search(self, query: str, *, max_results: int = 5) -> list[WebSearchResult]:
        cleaned = query.strip()
        if not cleaned:
            return []
        limit = max(1, min(10, int(max_results)))
        url = f"{self.base_url}/models/{self.model}:generateContent"
        prompt = (
            "Find official documentation and authoritative troubleshooting sources for: "
            f"{cleaned}. Return a concise 2-3 sentence factual summary grounded in web sources."
        )
        payload = {
            "contents": [{"role": "user", "parts": [{"text": prompt}]}],
            "tools": [{"google_search": {}}],
            "generationConfig": {"temperature": 0.0, "maxOutputTokens": 320},
        }
        req = Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "x-goog-api-key": self._api_key,
                "User-Agent": _DEFAULT_USER_AGENT,
            },
            method="POST",
        )
        try:
            with urlopen(req, timeout=self.timeout_s) as resp:  # noqa: S310
                data: Any = json.loads(resp.read(512_000).decode("utf-8", errors="replace"))
        except HTTPError as exc:
            raise RuntimeError(f"Gemini search failed: HTTP {exc.code}") from None
        except (URLError, TimeoutError) as exc:
            raise RuntimeError(f"Gemini search failed: {type(exc).__name__}") from None

        return parse_gemini_grounding_results(data, max_results=limit)


class CachedFallbackWebSearchProvider:
    """Wraps ordered search providers with TTL cache and per-provider circuit breaker."""

    def __init__(
        self,
        providers: list[WebSearchProviderPort],
        *,
        cache_ttl_s: float = 300.0,
        cooldown_s: float = 90.0,
        max_cache_entries: int = 256,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not providers:
            raise ValueError("At least one web search provider is required")
        self._providers = list(providers)
        self._cache_ttl_s = max(0.0, cache_ttl_s)
        self._cooldown_s = max(1.0, cooldown_s)
        self._max_cache_entries = max(1, max_cache_entries)
        self._clock = clock
        self._lock = threading.Lock()
        self._cache: dict[tuple[str, int], tuple[float, list[WebSearchResult]]] = {}
        self._cooldown_until: dict[str, float] = {}

    @property
    def provider_name(self) -> str:
        return "+".join(p.provider_name for p in self._providers)

    def _ordered_candidates(self, now: float) -> list[WebSearchProviderPort]:
        with self._lock:
            ready = [
                p
                for p in self._providers
                if self._cooldown_until.get(p.provider_name, 0.0) <= now
            ]
            if ready:
                return ready
            # All providers are in cooldown; probe the one expiring soonest.
            return [
                min(
                    self._providers,
                    key=lambda p: self._cooldown_until.get(p.provider_name, 0.0),
                )
            ]

    def search(self, query: str, *, max_results: int = 5) -> list[WebSearchResult]:
        cleaned = " ".join(query.strip().split())
        if not cleaned:
            return []
        limit = max(1, min(10, int(max_results)))
        cache_key = (cleaned.lower(), limit)
        now = self._clock()

        if self._cache_ttl_s > 0:
            with self._lock:
                cached = self._cache.get(cache_key)
                if cached is not None and cached[0] > now:
                    return list(cached[1])
                if cached is not None:
                    self._cache.pop(cache_key, None)

        candidates = self._ordered_candidates(now)
        last_error: Exception | None = None
        for provider in candidates:
            try:
                hits = provider.search(cleaned, max_results=limit)
            except Exception as exc:
                last_error = exc
                logger.warning(
                    "Web search provider %s failed; cooling down for %.0fs: %s",
                    provider.provider_name,
                    self._cooldown_s,
                    exc,
                )
                with self._lock:
                    self._cooldown_until[provider.provider_name] = self._clock() + self._cooldown_s
                continue

            with self._lock:
                self._cooldown_until.pop(provider.provider_name, None)
                if hits and self._cache_ttl_s > 0:
                    if cache_key in self._cache:
                        self._cache.pop(cache_key, None)
                    elif len(self._cache) >= self._max_cache_entries:
                        oldest = next(iter(self._cache))
                        self._cache.pop(oldest, None)
                    self._cache[cache_key] = (self._clock() + self._cache_ttl_s, list(hits))
            return hits

        if last_error is not None:
            raise last_error
        return []


def _instantiate_single_provider(name: str, timeout_s: float) -> WebSearchProviderPort | None:
    if name in {"duckduckgo", "ddg"}:
        return DuckDuckGoWebSearchProvider(timeout_s=timeout_s)
    if name == "tavily":
        api_key = os.environ.get("TAVILY_API_KEY", "").strip()
        if not api_key:
            return None
        return TavilyWebSearchProvider(api_key=api_key, timeout_s=timeout_s)
    if name == "searxng":
        base_url = os.environ.get("SEARXNG_BASE_URL", "").strip()
        if not base_url:
            return None
        return SearxngWebSearchProvider(base_url=base_url, timeout_s=timeout_s)
    if name in {"gemini_search", "gemini", "google_search"}:
        api_key = os.environ.get("GEMINI_API_KEY", "").strip()
        if not api_key:
            return None
        model = (
            os.environ.get("GEMINI_SEARCH_MODEL")
            or os.environ.get("GEMINI_MODEL")
            or "gemini-2.5-flash"
        ).strip()
        base_url = (
            os.environ.get("GEMINI_BASE_URL")
            or "https://generativelanguage.googleapis.com/v1beta"
        ).strip()
        return GeminiGroundingWebSearchProvider(
            api_key=api_key,
            model=model,
            base_url=base_url,
            timeout_s=max(timeout_s, 15.0),
        )
    logger.warning("Unknown web search provider %r; skipping.", name)
    return None


def _read_clamped_float(env_name: str, default: float, low: float, high: float) -> float:
    raw = os.environ.get(env_name, "").strip()
    if not raw:
        return default
    try:
        return max(low, min(high, float(raw)))
    except ValueError:
        return default


def create_web_search_provider_from_env() -> WebSearchProviderPort | None:
    """Instantiate a cached, circuit-broken, auto-fallback web search chain from env."""
    timeout_s = _read_clamped_float("WEB_SEARCH_TIMEOUT_S", 8.0, 1.0, 30.0)
    cache_ttl_s = _read_clamped_float("WEB_SEARCH_CACHE_TTL_S", 300.0, 0.0, 3600.0)
    cooldown_s = _read_clamped_float("WEB_SEARCH_COOLDOWN_S", 90.0, 15.0, 600.0)

    raw_chain = os.environ.get("WEB_SEARCH_PROVIDERS", "").strip()
    if raw_chain:
        names = [part.strip().lower() for part in raw_chain.split(",") if part.strip()]
        if any(n in {"none", "disabled", "off"} for n in names) and len(names) == 1:
            return None
    else:
        primary = (os.environ.get("WEB_SEARCH_PROVIDER") or "duckduckgo").strip().lower()
        if primary in {"none", "disabled", "off", ""}:
            return None
        names = [primary]
        # Auto-append configured backups so DuckDuckGo rate-limits fall back transparently.
        for backup in ("tavily", "searxng", "gemini_search"):
            if backup not in names:
                names.append(backup)

    providers: list[WebSearchProviderPort] = []
    seen: set[str] = set()
    for name in names:
        if name == "ddg":
            canonical = "duckduckgo"
        elif name in {"gemini", "google_search"}:
            canonical = "gemini_search"
        else:
            canonical = name
        if canonical in seen or canonical in {"none", "disabled", "off"}:
            continue
        seen.add(canonical)
        inst = _instantiate_single_provider(canonical, timeout_s)
        if inst is not None:
            providers.append(inst)

    if not providers:
        return None
    return CachedFallbackWebSearchProvider(
        providers,
        cache_ttl_s=cache_ttl_s,
        cooldown_s=cooldown_s,
    )

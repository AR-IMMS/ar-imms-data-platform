"""Pluggable read-only Web Search provider adapter for AI SRE Copilot.

Configured via ``WEB_SEARCH_PROVIDER``:
- ``duckduckgo`` / ``ddg`` (default): free HTML search, no API key required.
- ``tavily``: Tavily Search API (requires ``TAVILY_API_KEY``).
- ``searxng``: self-hosted SearXNG JSON API (requires ``SEARXNG_BASE_URL``).
- ``none`` / ``disabled`` / ``off``: disables web search completely.
"""

from __future__ import annotations

import json
import logging
import os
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
                html_text = resp.read(512_000).decode("utf-8", errors="replace")
        except (HTTPError, URLError, TimeoutError) as exc:
            raise RuntimeError(f"DuckDuckGo search failed: {type(exc).__name__}: {exc}") from None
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


def create_web_search_provider_from_env() -> WebSearchProviderPort | None:
    """Instantiate the configured web search provider from environment variables."""
    name = (os.environ.get("WEB_SEARCH_PROVIDER") or "duckduckgo").strip().lower()
    raw_timeout = os.environ.get("WEB_SEARCH_TIMEOUT_S", "8").strip()
    try:
        timeout_s = max(1.0, min(30.0, float(raw_timeout)))
    except ValueError:
        timeout_s = 8.0

    if name in {"none", "disabled", "off", ""}:
        return None
    if name in {"duckduckgo", "ddg"}:
        return DuckDuckGoWebSearchProvider(timeout_s=timeout_s)
    if name == "tavily":
        api_key = os.environ.get("TAVILY_API_KEY", "").strip()
        if not api_key:
            logger.warning(
                "WEB_SEARCH_PROVIDER=tavily requires TAVILY_API_KEY; web search disabled."
            )
            return None
        return TavilyWebSearchProvider(api_key=api_key, timeout_s=timeout_s)
    if name == "searxng":
        base_url = os.environ.get("SEARXNG_BASE_URL", "").strip()
        if not base_url:
            logger.warning(
                "WEB_SEARCH_PROVIDER=searxng requires SEARXNG_BASE_URL; web search disabled."
            )
            return None
        return SearxngWebSearchProvider(base_url=base_url, timeout_s=timeout_s)

    logger.warning("Unknown WEB_SEARCH_PROVIDER=%r; disabling web search.", name)
    return None

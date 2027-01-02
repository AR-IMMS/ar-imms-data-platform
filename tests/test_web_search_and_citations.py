"""Tests for pluggable Web Search providers, human asset names, and citations."""

from __future__ import annotations

from typing import Any

from ai_runtime.harness.registry import build_default_sre_tool_registry
from ai_runtime.harness.runner import SreAgentHarness
from ai_runtime.web_search import (
    DuckDuckGoWebSearchProvider,
    SearxngWebSearchProvider,
    TavilyWebSearchProvider,
    WebSearchResult,
    create_web_search_provider_from_env,
    parse_duckduckgo_html,
)
from contracts.v1 import ChatRequestV1, LLMMessage, LLMResponse, LLMToolCall, LLMToolSpec


class _FakeWebSearchProvider:
    provider_name = "fake_ddg"

    def __init__(self, results: list[WebSearchResult]) -> None:
        self._results = results

    def search(self, query: str, *, max_results: int = 5) -> list[WebSearchResult]:
        return self._results[:max_results]


class _FakeCoreClient:
    def __init__(self) -> None:
        self.uid = "3766e707-1235-42f1-ac15-0903ab9654b6"

    def search_assets(self, search: str, *, limit: int = 10) -> list[dict[str, Any]]:
        return [{"id": self.uid, "name": "LENOVO CHENIEE 01", "asset_ref": f"asset:{self.uid}"}]

    def get_asset(self, asset_id: str) -> dict[str, Any]:
        if asset_id == self.uid:
            return {"data": {"id": self.uid, "name": "LENOVO CHENIEE 01"}}
        return {"data": {"id": asset_id}}

    def get_blast_radius(self, asset_ref: str, *, depth: int = 2) -> dict[str, Any]:
        return {"data": {"impacted": []}}

    def list_incidents(self, **_: Any) -> dict[str, Any]:
        return {
            "data": [
                {
                    "incident_id": "inc-abc-1",
                    "title": f"Host CPU Utilization High on asset:{self.uid}",
                    "root_asset_ref": f"asset:{self.uid}",
                    "status": "CANDIDATE",
                    "severity": "HIGH",
                }
            ]
        }

    def get_incident(self, incident_id: str) -> dict[str, Any]:
        return {
            "data": {
                "incident_id": incident_id,
                "title": f"Host CPU Utilization High on asset:{self.uid}",
                "root_asset_ref": f"asset:{self.uid}",
                "asset_refs": [f"asset:{self.uid}"],
                "status": "CANDIDATE",
                "severity": "HIGH",
            }
        }


class _ToolCallingLLM:
    provider_name = "mock"
    model_name = "mock-1"

    def __init__(self, calls: list[LLMToolCall], final_text: str) -> None:
        self._calls = calls
        self._final_text = final_text
        self._turn = 0

    def generate_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec] | None = None,
    ) -> LLMResponse:
        self._turn += 1
        if self._turn == 1:
            return LLMResponse(
                content="",
                tool_calls=self._calls,
                finish_reason="tool_calls",
                model=self.model_name,
                provider=self.provider_name,
            )
        return LLMResponse(
            content=self._final_text,
            tool_calls=[],
            finish_reason="stop",
            model=self.model_name,
            provider=self.provider_name,
        )


def test_parse_duckduckgo_html_unwraps_uddg_and_filters_unsafe_urls() -> None:
    html = """
    <div class="result">
      <a class="result__a" href="//duckduckgo.com/l/?uddg=https%3A%2F%2Fdocs.kernel.org%2Fadmin-guide%2Fmm%2Foom.html">Linux OOM Docs</a>
      <a class="result__snippet">Kernel documentation for out-of-memory killer.</a>
    </div>
    <div class="result">
      <a class="result__a" href="javascript:alert(1)">Bad Link</a>
      <a class="result__snippet">Should be skipped.</a>
    </div>
    <div class="result">
      <a class="result__a" href="https://kubernetes.io/docs/concepts/workloads/">Kubernetes Docs</a>
      <span class="result__snippet">Official Kubernetes workload reference.</span>
    </div>
    """
    hits = parse_duckduckgo_html(html, max_results=5)
    assert len(hits) == 2
    assert hits[0].url == "https://docs.kernel.org/admin-guide/mm/oom.html"
    assert hits[0].domain == "docs.kernel.org"
    assert hits[0].title == "Linux OOM Docs"
    assert hits[0].snippet == "Kernel documentation for out-of-memory killer."
    assert hits[1].url == "https://kubernetes.io/docs/concepts/workloads/"


def test_create_web_search_provider_from_env(monkeypatch: Any) -> None:
    from ai_runtime.web_search import CachedFallbackWebSearchProvider

    monkeypatch.delenv("WEB_SEARCH_PROVIDER", raising=False)
    monkeypatch.delenv("WEB_SEARCH_PROVIDERS", raising=False)
    monkeypatch.delenv("TAVILY_API_KEY", raising=False)
    monkeypatch.delenv("SEARXNG_BASE_URL", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    default_provider = create_web_search_provider_from_env()
    assert isinstance(default_provider, CachedFallbackWebSearchProvider)
    assert default_provider.provider_name == "duckduckgo"

    monkeypatch.setenv("WEB_SEARCH_PROVIDER", "disabled")
    assert create_web_search_provider_from_env() is None

    monkeypatch.setenv("WEB_SEARCH_PROVIDER", "tavily")
    monkeypatch.delenv("TAVILY_API_KEY", raising=False)
    assert create_web_search_provider_from_env() is None
    monkeypatch.setenv("TAVILY_API_KEY", "tvly-test-key")
    tavily_provider = create_web_search_provider_from_env()
    assert isinstance(tavily_provider, CachedFallbackWebSearchProvider)
    assert tavily_provider.provider_name == "tavily"

    monkeypatch.setenv("WEB_SEARCH_PROVIDER", "searxng")
    monkeypatch.delenv("TAVILY_API_KEY", raising=False)
    monkeypatch.delenv("SEARXNG_BASE_URL", raising=False)
    assert create_web_search_provider_from_env() is None
    monkeypatch.setenv("SEARXNG_BASE_URL", "http://searxng.internal:8080")
    searxng_provider = create_web_search_provider_from_env()
    assert isinstance(searxng_provider, CachedFallbackWebSearchProvider)
    assert searxng_provider.provider_name == "searxng"

    monkeypatch.setenv("WEB_SEARCH_PROVIDER", "gemini_search")
    monkeypatch.delenv("SEARXNG_BASE_URL", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    assert create_web_search_provider_from_env() is None
    monkeypatch.setenv("GEMINI_API_KEY", "AIza-test-secret")
    gemini_provider = create_web_search_provider_from_env()
    assert isinstance(gemini_provider, CachedFallbackWebSearchProvider)
    assert gemini_provider.provider_name == "gemini_search"


def test_harness_emits_web_and_internal_citations_and_resolves_asset_names() -> None:
    web_hit = WebSearchResult(
        title="PostgreSQL Out of Memory",
        url="https://www.postgresql.org/docs/current/runtime-config-resource.html",
        snippet="Memory tuning guide.",
        domain="postgresql.org",
        provider="fake_ddg",
    )
    registry = build_default_sre_tool_registry(
        core_client=_FakeCoreClient(),  # type: ignore[arg-type]
        web_search_provider=_FakeWebSearchProvider([web_hit]),
    )
    llm = _ToolCallingLLM(
        calls=[
            LLMToolCall(call_id="c1", name="list_node_incidents", arguments={"days": 30}),
            LLMToolCall(call_id="c2", name="search_web", arguments={"query": "postgresql oom"}),
        ],
        final_text="Đã kiểm tra LENOVO CHENIEE 01 và tài liệu PostgreSQL.",
    )
    harness = SreAgentHarness(registry, llm=llm)
    resp = harness.run_chat(
        ChatRequestV1(
            run_id="run-cite-1",
            session_id="sess-cite-1",
            message="Kiểm tra incident gần đây và tìm tài liệu khắc phục OOM",
            actor_id="usr-1",
            actor_role="IT_ADMIN",
            allowed_permissions=["incident:read", "asset:read"],
        )
    )
    assert any(ev.source == "web" and ev.query_ref == web_hit.url for ev in resp.evidence_refs)
    citation_sources = {c.get("source") for c in resp.citations}
    assert "incident" in citation_sources
    assert "web" in citation_sources
    inc_cit = next(c for c in resp.citations if c.get("source") == "incident")
    assert inc_cit["source_uri"] == "/incidents/inc-abc-1"
    assert "LENOVO CHENIEE 01" in inc_cit["title"]
    assert "asset:" not in inc_cit["title"]

    web_cit = next(c for c in resp.citations if c.get("source") == "web")
    assert web_cit["source_uri"] == web_hit.url
    assert web_cit["doc_id"] == "postgresql.org"


def test_cached_fallback_web_search_cache_key_and_circuit_breaker() -> None:
    from ai_runtime.web_search import CachedFallbackWebSearchProvider

    clock_val = 100.0
    calls: list[tuple[str, str, int]] = []

    class _CountingProvider:
        def __init__(self, name: str, should_fail: bool = False, empty: bool = False) -> None:
            self.provider_name = name
            self.should_fail = should_fail
            self.empty = empty

        def search(self, query: str, *, max_results: int = 5) -> list[WebSearchResult]:
            calls.append((self.provider_name, query, max_results))
            if self.should_fail:
                raise RuntimeError(f"{self.provider_name} CAPTCHA or rate-limit")
            if self.empty:
                return []
            return [
                WebSearchResult(
                    title=f"Hit from {self.provider_name} #{i}",
                    url=f"https://example.com/{self.provider_name}/{i}",
                    snippet="snippet",
                    domain="example.com",
                    provider=self.provider_name,
                )
                for i in range(max_results)
            ]

    ddg = _CountingProvider("duckduckgo", should_fail=True)
    tavily = _CountingProvider("tavily", should_fail=False)
    provider = CachedFallbackWebSearchProvider(
        [ddg, tavily],
        cache_ttl_s=300.0,
        cooldown_s=90.0,
        clock=lambda: clock_val,
    )

    # First query fails on ddg, falls back to tavily, caches (query, max_results=2).
    hits_2 = provider.search("postgres oom", max_results=2)
    assert len(hits_2) == 2
    assert hits_2[0].provider == "tavily"
    assert calls == [("duckduckgo", "postgres oom", 2), ("tavily", "postgres oom", 2)]

    # Same (query, max_results=2) hits cache with zero extra upstream calls.
    calls.clear()
    hits_cached = provider.search("  Postgres OOM ", max_results=2)
    assert len(hits_cached) == 2
    assert calls == []

    # Different max_results=4 bypasses cache AND skips cooled-down ddg directly!
    clock_val += 10.0
    hits_4 = provider.search("postgres oom", max_results=4)
    assert len(hits_4) == 4
    assert calls == [("tavily", "postgres oom", 4)]

    # After cooldown expires, ddg is probed again.
    clock_val += 100.0
    calls.clear()
    ddg.should_fail = False
    hits_recovered = provider.search("redis eviction", max_results=1)
    assert hits_recovered[0].provider == "duckduckgo"
    assert calls == [("duckduckgo", "redis eviction", 1)]

    # Empty results must not be cached.
    empty_prov = _CountingProvider("empty_p", empty=True)
    empty_wrap = CachedFallbackWebSearchProvider([empty_prov], cache_ttl_s=300.0)
    assert empty_wrap.search("nothing", max_results=3) == []
    assert empty_wrap.search("nothing", max_results=3) == []
    assert len([c for c in calls if c[0] == "empty_p"]) == 2


def test_create_web_search_provider_env_auto_fallback_chain(monkeypatch: Any) -> None:
    from ai_runtime.web_search import CachedFallbackWebSearchProvider

    monkeypatch.delenv("WEB_SEARCH_PROVIDERS", raising=False)
    monkeypatch.delenv("TAVILY_API_KEY", raising=False)
    monkeypatch.delenv("SEARXNG_BASE_URL", raising=False)
    monkeypatch.setenv("WEB_SEARCH_PROVIDER", "duckduckgo")
    monkeypatch.setenv("GEMINI_API_KEY", "AIza-test-secret")
    ddg_gemini = create_web_search_provider_from_env()
    assert isinstance(ddg_gemini, CachedFallbackWebSearchProvider)
    assert ddg_gemini.provider_name == "duckduckgo+gemini_search"

    monkeypatch.setenv("TAVILY_API_KEY", "tvly-key")
    monkeypatch.setenv("SEARXNG_BASE_URL", "http://searxng.local:8080")
    wrapped = create_web_search_provider_from_env()
    assert isinstance(wrapped, CachedFallbackWebSearchProvider)
    assert wrapped.provider_name == "duckduckgo+tavily+searxng+gemini_search"

    monkeypatch.setenv("WEB_SEARCH_PROVIDERS", "gemini_search,duckduckgo")
    custom = create_web_search_provider_from_env()
    assert isinstance(custom, CachedFallbackWebSearchProvider)
    assert custom.provider_name == "gemini_search+duckduckgo"


def test_parse_gemini_grounding_results_domain_snippets_and_safety() -> None:
    from ai_runtime.web_search import parse_gemini_grounding_results

    payload = {
        "candidates": [
            {
                "content": {"parts": [{"text": "Fallback summary from Gemini."}]},
                "groundingMetadata": {
                    "groundingChunks": [
                        {
                            "web": {
                                "uri": "https://vertexaisearch.cloud.google.com/grounding-api-redirect/AAA",
                                "title": "www.postgresql.org",
                            }
                        },
                        {
                            "web": {
                                "uri": "javascript:alert(1)",
                                "title": "evil.example",
                            }
                        },
                        {
                            "web": {
                                "uri": "https://vertexaisearch.cloud.google.com/grounding-api-redirect/AAA",
                                "title": "duplicate.example",
                            }
                        },
                        {
                            "web": {
                                "uri": "https://kubernetes.io/docs/concepts/",
                                "title": "Kubernetes Documentation",
                            }
                        },
                    ],
                    "groundingSupports": [
                        {
                            "segment": {"text": "Raise max_connections or use PgBouncer."},
                            "groundingChunkIndices": [0],
                        }
                    ],
                },
            }
        ]
    }
    hits = parse_gemini_grounding_results(payload, max_results=5)
    assert len(hits) == 2
    assert hits[0].domain == "postgresql.org"
    assert hits[0].url == "https://vertexaisearch.cloud.google.com/grounding-api-redirect/AAA"
    assert hits[0].snippet == "Raise max_connections or use PgBouncer."
    assert hits[0].provider == "gemini_search"
    assert hits[1].domain == "kubernetes.io"
    assert hits[1].snippet == "Fallback summary from Gemini."


def test_gemini_grounding_provider_header_payload_and_secret_free_error(monkeypatch: Any) -> None:
    import io
    import json
    from urllib.error import HTTPError

    import ai_runtime.web_search as ws_mod
    from ai_runtime.web_search import GeminiGroundingWebSearchProvider

    captured: dict[str, Any] = {}

    class _FakeResp:
        def __enter__(self) -> "_FakeResp":
            return self

        def __exit__(self, *_: Any) -> None:
            return None

        def read(self, _n: int = -1) -> bytes:
            return json.dumps(
                {
                    "candidates": [
                        {
                            "content": {"parts": [{"text": "Grounded answer."}]},
                            "groundingMetadata": {
                                "groundingChunks": [
                                    {
                                        "web": {
                                            "uri": "https://vertexaisearch.cloud.google.com/grounding-api-redirect/XYZ",
                                            "title": "docs.docker.com",
                                        }
                                    }
                                ]
                            },
                        }
                    ]
                }
            ).encode("utf-8")

    def _fake_urlopen(req: Any, timeout: float = 0) -> _FakeResp:
        captured["url"] = req.full_url
        captured["headers"] = {k.lower(): v for k, v in req.header_items()}
        captured["body"] = json.loads(req.data.decode("utf-8"))
        captured["timeout"] = timeout
        return _FakeResp()

    monkeypatch.setattr(ws_mod, "urlopen", _fake_urlopen)
    secret = "AIza-SUPER-SECRET-TOKEN"
    provider = GeminiGroundingWebSearchProvider(secret, model="gemini-2.5-flash", timeout_s=15.0)
    hits = provider.search("docker oom killed 137", max_results=3)

    assert len(hits) == 1
    assert hits[0].domain == "docs.docker.com"
    assert secret not in captured["url"]
    assert captured["headers"].get("x-goog-api-key") == secret
    assert captured["body"]["tools"] == [{"google_search": {}}]
    assert captured["timeout"] == 15.0

    def _fail_urlopen(req: Any, timeout: float = 0) -> Any:
        raise HTTPError(req.full_url, 429, "Too Many Requests", {}, io.BytesIO(b"quota"))  # type: ignore[arg-type]

    monkeypatch.setattr(ws_mod, "urlopen", _fail_urlopen)
    try:
        provider.search("docker oom killed 137")
        raise AssertionError("Expected RuntimeError")
    except RuntimeError as exc:
        assert "HTTP 429" in str(exc)
        assert secret not in str(exc)


def test_snapshot_builder_server_wires_web_search_tool() -> None:
    from types import SimpleNamespace

    from snapshot_builder.server import _build_tool_registry_from_env

    fake_snapshot = SimpleNamespace(builder=SimpleNamespace())
    reg_with = _build_tool_registry_from_env(
        fake_snapshot,  # type: ignore[arg-type]
        retriever=None,
        core_client=None,
        web_search_provider=_FakeWebSearchProvider([]),
    )
    assert "search_web" in {s.name for s in reg_with.specs()}

    reg_without = _build_tool_registry_from_env(
        fake_snapshot,  # type: ignore[arg-type]
        retriever=None,
        core_client=None,
        web_search_provider=None,
    )
    assert "search_web" not in {s.name for s in reg_without.specs()}


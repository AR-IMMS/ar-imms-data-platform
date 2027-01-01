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
    monkeypatch.delenv("WEB_SEARCH_PROVIDER", raising=False)
    default_provider = create_web_search_provider_from_env()
    assert isinstance(default_provider, DuckDuckGoWebSearchProvider)

    monkeypatch.setenv("WEB_SEARCH_PROVIDER", "disabled")
    assert create_web_search_provider_from_env() is None

    monkeypatch.setenv("WEB_SEARCH_PROVIDER", "tavily")
    monkeypatch.delenv("TAVILY_API_KEY", raising=False)
    assert create_web_search_provider_from_env() is None
    monkeypatch.setenv("TAVILY_API_KEY", "tvly-test-key")
    assert isinstance(create_web_search_provider_from_env(), TavilyWebSearchProvider)

    monkeypatch.setenv("WEB_SEARCH_PROVIDER", "searxng")
    monkeypatch.delenv("SEARXNG_BASE_URL", raising=False)
    assert create_web_search_provider_from_env() is None
    monkeypatch.setenv("SEARXNG_BASE_URL", "http://searxng.internal:8080")
    assert isinstance(create_web_search_provider_from_env(), SearxngWebSearchProvider)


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

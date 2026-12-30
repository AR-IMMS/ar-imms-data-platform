"""Tests for CoreBackendReadOnlyClient internal SRE routes and harness name resolution."""

from __future__ import annotations

import json
import time
from typing import Any

import pytest

from ai_runtime.harness import core_client as core_client_mod
from ai_runtime.harness.core_client import CoreBackendReadOnlyClient
from ai_runtime.harness.registry import build_default_sre_tool_registry
from contracts.v1 import ToolContextV1


class _FakeResp:
    def __init__(self, payload: dict[str, Any]) -> None:
        self._bytes = json.dumps(payload).encode("utf-8")

    def read(self) -> bytes:
        return self._bytes

    def __enter__(self) -> _FakeResp:
        return self

    def __exit__(self, *args: object) -> bool:
        return False


def test_core_client_hits_internal_sre_routes_and_unwraps_envelopes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[tuple[str, str]] = []

    def _fake_urlopen(req: Any, timeout: float = 0) -> _FakeResp:
        _ = timeout
        seen.append((req.full_url, req.headers.get("Authorization", "")))
        if "/internal/sre/incidents?" in req.full_url:
            return _FakeResp({"data": [{"incident_id": "inc-1"}], "pagination": {}})
        if "/internal/sre/incidents/inc-1" in req.full_url:
            return _FakeResp({"data": {"incident_id": "inc-1", "title": "CPU"}, "meta": {}})
        if "/internal/sre/assets?" in req.full_url:
            return _FakeResp({
                "data": {"items": [{"id": "uuid-1", "asset_ref": "asset:uuid-1", "name": "Chennie"}]},
                "meta": {},
            })
        if "/internal/sre/assets/uuid-1" in req.full_url:
            return _FakeResp({"data": {"id": "uuid-1", "name": "Chennie"}, "meta": {}})
        if "/internal/sre/asset-graph/blast-radius?" in req.full_url:
            return _FakeResp({"data": {"root_asset_ref": "asset:uuid-1", "impacted": []}, "meta": {}})
        raise AssertionError(f"Unexpected URL: {req.full_url}")

    monkeypatch.setattr(core_client_mod, "urlopen", _fake_urlopen)
    client = CoreBackendReadOnlyClient("http://core-backend:8080", service_token="tok-sre")

    inc_list = client.list_incidents(
        asset_ref="asset:uuid-1",
        status="OPEN",
        from_iso="2026-11-30T00:00:00Z",
        page_size=25,
    )
    assert inc_list["data"][0]["incident_id"] == "inc-1"

    inc_detail = client.get_incident("inc-1")
    assert inc_detail == {"incident_id": "inc-1", "title": "CPU"}

    assets = client.search_assets("Chennie", limit=5)
    assert assets == [{"id": "uuid-1", "asset_ref": "asset:uuid-1", "name": "Chennie"}]

    asset = client.get_asset("uuid-1")
    assert asset == {"id": "uuid-1", "name": "Chennie"}

    blast = client.get_blast_radius("asset:uuid-1", depth=3)
    assert blast == {"root_asset_ref": "asset:uuid-1", "impacted": []}

    assert all(auth == "Bearer tok-sre" for _, auth in seen)
    assert "from=2026-11-30T00%3A00%3A00Z" in seen[0][0]
    assert "depth=3" in seen[4][0]


def test_registry_resolves_human_node_name_and_forwards_from_iso() -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    class _FakeCore:
        def search_assets(self, search: str, *, limit: int = 10) -> list[dict[str, Any]]:
            calls.append(("search_assets", {"search": search, "limit": limit}))
            if search.lower() == "chennie":
                return [{"id": "uuid-chennie", "asset_ref": "asset:uuid-chennie", "name": "Chennie"}]
            return []

        def list_incidents(
            self,
            *,
            asset_ref: str | None = None,
            status: str | None = None,
            from_iso: str | None = None,
            search: str | None = None,
            page_size: int = 20,
        ) -> dict[str, Any]:
            calls.append((
                "list_incidents",
                {"asset_ref": asset_ref, "status": status, "from_iso": from_iso, "search": search, "page_size": page_size},
            ))
            return {"data": [{"incident_id": "inc-chennie-1"}]}

        def get_asset(self, asset_id: str) -> dict[str, Any]:
            calls.append(("get_asset", {"asset_id": asset_id}))
            return {"id": asset_id, "name": "Chennie"}

        def get_blast_radius(self, asset_ref: str, *, depth: int = 2) -> dict[str, Any]:
            calls.append(("get_blast_radius", {"asset_ref": asset_ref, "depth": depth}))
            return {"root_asset_ref": asset_ref, "impacted": []}

    reg = build_default_sre_tool_registry(core_client=_FakeCore())  # type: ignore[arg-type]
    ctx = ToolContextV1(
        run_id="run-1",
        actor_id="u1",
        actor_role="IT_ADMIN",
        allowed_permissions=["incident:read", "asset:read"],
        deadline_ts=time.monotonic() + 30.0,
    )

    inc_res = reg.execute("c1", "list_node_incidents", {"asset_ref": "Chennie", "days": 30}, ctx, {})
    assert inc_res.ok is True
    assert inc_res.data["asset_ref"] == "asset:uuid-chennie"
    assert inc_res.data["from"].endswith("Z")
    assert calls[1][0] == "list_incidents"
    assert calls[1][1]["asset_ref"] == "asset:uuid-chennie"
    assert calls[1][1]["from_iso"] is not None

    topo_res = reg.execute("c2", "get_asset_topology", {"asset_ref": "node:Chennie"}, ctx, {})
    assert topo_res.ok is True
    assert topo_res.data["asset_ref"] == "asset:uuid-chennie"
    assert ("get_asset", {"asset_id": "uuid-chennie"}) in calls
    assert ("get_blast_radius", {"asset_ref": "asset:uuid-chennie", "depth": 2}) in calls

    miss_res = reg.execute("c3", "get_asset_topology", {"asset_ref": "GhostNode"}, ctx, {})
    assert miss_res.ok is False and miss_res.error_code == "NO_DATA"


def test_core_client_blocks_redirect_and_raises_typed_http_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import io
    from urllib.error import HTTPError

    class _FakeOpener:
        def open(self, req: Any, timeout: float = 0) -> Any:
            _ = timeout
            raise HTTPError(req.full_url, 302, "Redirect blocked", {}, io.BytesIO(b""))

    client = CoreBackendReadOnlyClient("http://core-backend:8080", service_token="tok-sre")
    monkeypatch.setattr(client, "_opener", _FakeOpener())

    with pytest.raises(core_client_mod.CoreBackendHTTPError) as exc_info:
        client.get_incident("inc-1")
    assert exc_info.value.status_code == 302

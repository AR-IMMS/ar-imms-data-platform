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


def test_registry_asset_scope_enforcement_ambiguity_upstream_error_and_non_asset_ref() -> None:
    calls: list[str] = []

    class _FakeCore:
        def search_assets(self, search: str, *, limit: int = 10) -> list[dict[str, Any]]:
            _ = limit
            if search.lower() == "allowed-node":
                return [{"id": "u-1", "asset_ref": "asset:u-1", "name": "allowed-node"}]
            if search.lower() == "other-node":
                return [{"id": "u-2", "asset_ref": "asset:u-2", "name": "other-node"}]
            if search.lower() == "dup":
                return [
                    {"id": "u-1", "asset_ref": "asset:u-1", "name": "dup-a"},
                    {"id": "u-2", "asset_ref": "asset:u-2", "name": "dup-b"},
                ]
            if search.lower() == "boom":
                raise core_client_mod.CoreBackendHTTPError(503, "/api/v1/internal/sre/assets")
            return []

        def list_incidents(self, **kwargs: Any) -> dict[str, Any]:
            calls.append(f"list_incidents:{kwargs.get('asset_ref')}")
            return {"data": []}

        def get_incident(self, incident_id: str) -> dict[str, Any]:
            if incident_id == "inc-allowed":
                return {"incident_id": incident_id, "root_asset_ref": "asset:u-1"}
            return {"incident_id": incident_id, "root_asset_ref": "asset:u-9"}

        def get_asset(self, asset_id: str) -> dict[str, Any]:
            calls.append(f"get_asset:{asset_id}")
            return {"id": asset_id}

        def get_blast_radius(self, asset_ref: str, *, depth: int = 2) -> dict[str, Any]:
            _ = depth
            calls.append(f"get_blast_radius:{asset_ref}")
            return {"root_asset_ref": asset_ref, "impacted": []}

    reg = build_default_sre_tool_registry(core_client=_FakeCore())  # type: ignore[arg-type]
    # run_deterministic_rca omitted when rca_fn is None
    assert not reg.has("run_deterministic_rca")

    scoped_ctx = ToolContextV1(
        run_id="r-scoped",
        actor_id="u1",
        actor_role="OPERATOR",
        allowed_asset_refs=["asset:u-1", "rack:rack-hcm-a01"],
        allowed_permissions=["incident:read", "asset:read", "monitoring:read"],
        deadline_ts=time.monotonic() + 30.0,
    )

    # Empty asset_ref bypass blocked
    empty_res = reg.execute("c1", "list_node_incidents", {}, scoped_ctx, {})
    assert empty_res.ok is False and empty_res.error_code == "POLICY_DENIED"

    # Non-resolving scoped tools block friendly names immediately in PreToolHook
    logs_deny = reg.execute("c1b", "query_loki_logs", {"asset_ref": "allowed-node"}, scoped_ctx, {})
    assert logs_deny.ok is False and logs_deny.error_code == "POLICY_DENIED"
    metrics_deny = reg.execute(
        "c1c", "query_metrics_catalog", {"asset_refs": ["other-node"]}, scoped_ctx, {}
    )
    assert metrics_deny.ok is False and metrics_deny.error_code == "POLICY_DENIED"

    # Friendly name inside allowed_asset_refs succeeds
    ok_res = reg.execute("c2", "list_node_incidents", {"asset_ref": "allowed-node"}, scoped_ctx, {})
    assert ok_res.ok is True and ok_res.data["asset_ref"] == "asset:u-1"

    # Friendly name outside allowed_asset_refs denied AFTER resolution (no list_incidents call!)
    deny_res = reg.execute("c3", "list_node_incidents", {"asset_ref": "other-node"}, scoped_ctx, {})
    assert deny_res.ok is False and deny_res.error_code == "POLICY_DENIED"
    assert "list_incidents:asset:u-2" not in calls

    # get_incident_detail enforces scope on incident's asset refs
    inc_ok = reg.execute("c4", "get_incident_detail", {"incident_id": "inc-allowed"}, scoped_ctx, {})
    assert inc_ok.ok is True
    inc_deny = reg.execute("c5", "get_incident_detail", {"incident_id": "inc-other"}, scoped_ctx, {})
    assert inc_deny.ok is False and inc_deny.error_code == "POLICY_DENIED"

    # Upstream 503 surfaces as UPSTREAM_ERROR (never swallowed)
    err_res = reg.execute("c6", "list_node_incidents", {"asset_ref": "boom"}, scoped_ctx, {})
    assert err_res.ok is False and err_res.error_code == "UPSTREAM_ERROR"

    # Ambiguous lookup returns explicit error
    amb_res = reg.execute("c7", "get_asset_topology", {"asset_ref": "dup"}, scoped_ctx, {})
    assert amb_res.ok is False and amb_res.error_code == "INVALID_ARGS"
    assert "Ambiguous" in (amb_res.error_message or "")

    # Non-asset canonical ref skips get_asset and returns real blast_radius
    rack_res = reg.execute("c8", "get_asset_topology", {"asset_ref": "rack:rack-hcm-a01"}, scoped_ctx, {})
    assert rack_res.ok is True
    assert rack_res.data["asset"] is None
    assert rack_res.data["blast_radius"]["root_asset_ref"] == "rack:rack-hcm-a01"
    assert "get_asset:rack-hcm-a01" not in calls
    assert "get_blast_radius:rack:rack-hcm-a01" in calls


def test_core_client_forwards_severity_and_sort_and_formats_http_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen_urls: list[str] = []

    def _fake_urlopen(req: Any, timeout: float = 0) -> _FakeResp:
        _ = timeout
        seen_urls.append(req.full_url)
        return _FakeResp({"data": [], "pagination": {}})

    monkeypatch.setattr(core_client_mod, "urlopen", _fake_urlopen)
    client = CoreBackendReadOnlyClient("http://core-backend:8080", service_token="tok-sre")

    client.list_incidents(severity="CRITICAL", sort="opened_at_desc", page_size=100)
    assert "severity=CRITICAL" in seen_urls[0]
    assert "sort=opened_at_desc" in seen_urls[0]
    assert "page_size=100" in seen_urls[0]

    client.list_incidents(page_size=20)
    assert "severity=" not in seen_urls[1]
    assert "sort=" not in seen_urls[1]

    err_with_json = core_client_mod.CoreBackendHTTPError(
        400,
        "/api/v1/internal/sre/incidents",
        json.dumps(
            {
                "title": "Request validation failed",
                "detail": "One or more request fields are invalid.",
                "errors": [
                    {
                        "field": ["status"],
                        "code": "INVALID_VALUE",
                        "message": "Invalid option",
                    }
                ],
            }
        ),
    )
    assert "status: Invalid option" in str(err_with_json)
    assert str(err_with_json).startswith(
        "core-backend GET /api/v1/internal/sre/incidents HTTP 400: "
    )

    err_empty = core_client_mod.CoreBackendHTTPError(
        502, "/api/v1/internal/sre/incidents", ""
    )
    assert str(err_empty) == "core-backend GET /api/v1/internal/sre/incidents HTTP 502"


def test_registry_normalizes_incident_status_and_severity_filters() -> None:
    recorded_calls: list[dict[str, Any]] = []
    sample_incidents = [
        {"incident_id": "inc-cand", "status": "CANDIDATE", "severity": "CRITICAL"},
        {"incident_id": "inc-open", "status": "OPEN", "severity": "CRITICAL"},
        {"incident_id": "inc-inv", "status": "INVESTIGATING", "severity": "CRITICAL"},
        {"incident_id": "inc-rem", "status": "REMEDIATING", "severity": "CRITICAL"},
        {"incident_id": "inc-ver", "status": "VERIFYING", "severity": "CRITICAL"},
        {"incident_id": "inc-res", "status": "RESOLVED", "severity": "CRITICAL"},
        {"incident_id": "inc-clo", "status": "CLOSED", "severity": "CRITICAL"},
        {"incident_id": "inc-dis", "status": "DISMISSED", "severity": "CRITICAL"},
    ]

    class _FakeCore:
        def search_assets(self, search: str, *, limit: int = 10) -> list[dict[str, Any]]:
            _ = (search, limit)
            return []

        def list_incidents(
            self,
            *,
            asset_ref: str | None = None,
            status: str | None = None,
            severity: str | None = None,
            from_iso: str | None = None,
            search: str | None = None,
            sort: str | None = None,
            page_size: int = 20,
        ) -> dict[str, Any]:
            recorded_calls.append(
                {
                    "asset_ref": asset_ref,
                    "status": status,
                    "severity": severity,
                    "from_iso": from_iso,
                    "search": search,
                    "sort": sort,
                    "page_size": page_size,
                }
            )
            return {"data": list(sample_incidents)}

    reg = build_default_sre_tool_registry(core_client=_FakeCore())  # type: ignore[arg-type]
    ctx = ToolContextV1(
        run_id="run-norm",
        actor_id="u1",
        actor_role="IT_ADMIN",
        allowed_permissions=["incident:read"],
        deadline_ts=time.monotonic() + 30.0,
    )

    active_res = reg.execute(
        "c1",
        "list_node_incidents",
        {"status": "active", "severity": "critical", "days": 7},
        ctx,
        {},
    )
    assert active_res.ok is True
    assert recorded_calls[-1]["status"] is None
    assert recorded_calls[-1]["severity"] == "CRITICAL"
    assert recorded_calls[-1]["page_size"] == 100
    assert recorded_calls[-1]["sort"] == "opened_at_desc"
    returned_ids = [item["incident_id"] for item in active_res.data["incidents"]]
    assert returned_ids == ["inc-cand", "inc-open", "inc-inv", "inc-rem", "inc-ver"]

    open_res = reg.execute(
        "c2",
        "list_node_incidents",
        {"status": "open", "days": 7},
        ctx,
        {},
    )
    assert open_res.ok is True
    assert recorded_calls[-1]["status"] == "OPEN"
    assert recorded_calls[-1]["page_size"] == 25

    multi_res = reg.execute(
        "c3",
        "list_node_incidents",
        {"status": "open,investigating", "days": 7},
        ctx,
        {},
    )
    assert multi_res.ok is True
    assert recorded_calls[-1]["status"] is None
    assert [item["incident_id"] for item in multi_res.data["incidents"]] == [
        "inc-open",
        "inc-inv",
    ]

    calls_before_invalid = len(recorded_calls)
    bad_status = reg.execute(
        "c4", "list_node_incidents", {"status": "bogus"}, ctx, {}
    )
    assert bad_status.ok is False
    assert bad_status.error_code == "INVALID_ARGS"

    bad_severity = reg.execute(
        "c5", "list_node_incidents", {"severity": "sev0"}, ctx, {}
    )
    assert bad_severity.ok is False
    assert bad_severity.error_code == "INVALID_ARGS"
    assert len(recorded_calls) == calls_before_invalid

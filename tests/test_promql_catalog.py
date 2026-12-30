"""Unit tests for YAML PromQL catalog, explicit missing-metric reporting, and mock exporter."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from typing import Any
from urllib.error import URLError

import pytest

from contracts.v1 import AssetGraphNodeV1, HorizonWindowV1
from snapshot_builder.clients import prometheus as prom_mod
from snapshot_builder.clients.prometheus import PrometheusReadOnlyClient, load_promql_catalog

REPO_ROOT = Path(__file__).resolve().parents[1]


class _FakeResp:
    def __init__(self, payload: dict[str, Any]) -> None:
        self._bytes = json.dumps(payload).encode("utf-8")

    def read(self) -> bytes:
        return self._bytes

    def __enter__(self) -> _FakeResp:
        return self

    def __exit__(self, *args: object) -> bool:
        return False


def test_load_promql_catalog_groups_and_defaults() -> None:
    all_specs = load_promql_catalog()
    groups = {s.group for s in all_specs}
    assert {"cpu", "memory", "storage", "network", "thermal_hardware", "service_red"} <= groups
    assert len(all_specs) >= 10

    thermal = load_promql_catalog(groups=["thermal_hardware"])
    assert [s.name for s in thermal] == ["host.thermal.max_temp_c", "host.hardware.fan_rpm"]


def test_prometheus_reports_missing_metrics_and_isolates_query_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _fake_urlopen(req: Any, timeout: float = 0) -> _FakeResp:
        _ = timeout
        url = req.full_url
        if "system_cpu_time_seconds_total" in url:
            return _FakeResp({
                "status": "success",
                "data": {
                    "result": [{
                        "metric": {"node_id": "n-1"},
                        "values": [[1700000000, "0.75"]],
                    }]
                },
            })
        if "node_hwmon_temp_celsius" in url:
            return _FakeResp({"status": "success", "data": {"result": []}})
        if "system_network_dropped_total" in url:
            raise URLError("boom")
        return _FakeResp({"status": "success", "data": {"result": []}})

    monkeypatch.setattr(prom_mod, "urlopen", _fake_urlopen)
    client = PrometheusReadOnlyClient(
        "http://prom:9090",
        groups=["cpu", "thermal_hardware", "network"],
    )
    node = AssetGraphNodeV1(ref="asset:srv-1", kind="asset", id="srv-1", name="Srv 1", labels={"node_id": "n-1"})
    win = HorizonWindowV1(start_ms=1700000000_000, end_ms=1700000060_000, step_s=15)

    rows, refs, avail = client.fetch_metrics_with_availability([node], win)
    assert len(rows) == 1
    assert rows[0].metric_name == "host.cpu.utilization"
    assert len(refs) == len(avail)

    by_name = {a.metric_name: a for a in avail}
    assert by_name["host.cpu.utilization"].status == "present"
    assert by_name["host.thermal.max_temp_c"].status == "missing_no_series"
    assert "Chưa có dữ liệu metric" in (by_name["host.thermal.max_temp_c"].note or "")
    assert by_name["host.network.packet_drop_rate"].status == "query_error"


def test_mock_dc_exporter_renders_scenarios() -> None:
    spec = importlib.util.spec_from_file_location(
        "mock_dc_exporter", REPO_ROOT / "scripts" / "mock_dc_exporter.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    state = mod.ExporterState("node-sim-01")
    state.set_scenario("thermal_spike")
    out = state.render_metrics()
    assert 'node_hwmon_temp_celsius{node_id="node-sim-01",host_name="node-sim-01"} 89.50' in out

    state.set_scenario("disk_inode_full")
    out2 = state.render_metrics()
    assert "96.5" in out2
    assert "120.0" in out2

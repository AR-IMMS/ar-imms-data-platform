from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from storage.duckdb_client import DuckDBReadOnlyClient


def _write_v1_metrics_parquet(
    path: Path,
    rows: list[dict[str, object]],
    *,
    extra_host_ip: bool = False,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = [
        pa.field("schema_version", pa.string(), nullable=False),
        pa.field("event_time_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingested_time_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("node_id", pa.string(), nullable=False),
        pa.field("metric_name", pa.string(), nullable=False),
        pa.field("value", pa.float64(), nullable=True),
        pa.field("unit", pa.string(), nullable=True),
        pa.field("attributes", pa.map_(pa.string(), pa.string()), nullable=True),
    ]
    if extra_host_ip:
        fields.append(pa.field("host_ip", pa.string(), nullable=True))
    tbl = pa.Table.from_pylist(rows, schema=pa.schema(fields))
    pq.write_table(tbl, path, compression="zstd")


def _write_v1_logs_parquet(path: Path, rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema([
        pa.field("schema_version", pa.string(), nullable=False),
        pa.field("event_time_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingested_time_utc", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("node_id", pa.string(), nullable=False),
        pa.field("severity", pa.string(), nullable=True),
        pa.field("service_name", pa.string(), nullable=True),
        pa.field("body", pa.string(), nullable=True),
        pa.field("attributes", pa.map_(pa.string(), pa.string()), nullable=True),
    ])
    tbl = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(tbl, path, compression="zstd")


def test_m1_tolerant_consumer_additive_evolution_and_nullability(tmp_path: Path) -> None:
    t_day1 = datetime(2026, 12, 18, 23, 50, 0, tzinfo=timezone.utc)
    t_day2 = datetime(2026, 12, 19, 0, 5, 0, tzinfo=timezone.utc)
    ingested = datetime(2026, 12, 19, 0, 6, 0, tzinfo=timezone.utc)

    # Day 1: 8-column v1 schema with explicit NULLs (value=None, unit=None)
    _write_v1_metrics_parquet(
        tmp_path / "telemetry" / "v1" / "metrics" / "dt=2026-12-18" / "part-1.parquet",
        [
            {
                "schema_version": "1.0",
                "event_time_utc": t_day1,
                "ingested_time_utc": ingested,
                "node_id": "node-07",
                "metric_name": "system.cpu.utilization",
                "value": None,
                "unit": None,
                "attributes": [("core", "3")],
            }
        ],
    )
    # Day 2: additive evolution — extra 9th column host_ip
    _write_v1_metrics_parquet(
        tmp_path / "telemetry" / "v1" / "metrics" / "dt=2026-12-19" / "part-2.parquet",
        [
            {
                "schema_version": "1.0",
                "event_time_utc": t_day2,
                "ingested_time_utc": ingested,
                "node_id": "node-07",
                "metric_name": "system.cpu.utilization",
                "value": 0.91,
                "unit": "1",
                "attributes": [("core", "3"), ("device", "cpu0")],
                "host_ip": "10.0.0.7",
            }
        ],
        extra_host_ip=True,
    )

    client = DuckDBReadOnlyClient(tmp_path)
    rows = client.query_metrics_v1(
        node_id="node-07",
        start_utc=t_day1 - timedelta(minutes=5),
        end_utc=t_day2 + timedelta(minutes=5),
    )
    assert len(rows) == 2
    # Explicit nullability: None must never be coerced to 0.0 or ""
    assert rows[0]["value"] is None
    assert rows[0]["unit"] is None
    assert rows[0]["attributes"] == {"core": "3"}
    # Additive column host_ip is safely ignored via explicit column projection
    assert "host_ip" not in rows[1]
    assert rows[1]["value"] == 0.91
    assert rows[1]["attributes"]["device"] == "cpu0"


def test_m1_logs_v1_explicit_severity_and_nulls(tmp_path: Path) -> None:
    t0 = datetime(2026, 12, 19, 10, 0, 0, tzinfo=timezone.utc)
    _write_v1_logs_parquet(
        tmp_path / "telemetry" / "v1" / "logs" / "dt=2026-12-19" / "part-1.parquet",
        [
            {
                "schema_version": "1.0",
                "event_time_utc": t0,
                "ingested_time_utc": t0,
                "node_id": "node-07",
                "severity": "ERROR",
                "service_name": "edge-worker",
                "body": "disk full",
                "attributes": [("device", "nvme0n1")],
            },
            {
                "schema_version": "1.0",
                "event_time_utc": t0 + timedelta(seconds=5),
                "ingested_time_utc": t0 + timedelta(seconds=5),
                "node_id": "node-07",
                "severity": None,
                "service_name": None,
                "body": "unstructured line",
                "attributes": None,
            },
        ],
    )
    client = DuckDBReadOnlyClient(tmp_path)
    all_rows = client.query_logs_v1(node_id="node-07", start_utc=t0, end_utc=t0 + timedelta(minutes=1))
    assert len(all_rows) == 2
    assert all_rows[1]["severity"] is None
    assert all_rows[1]["service_name"] is None

    err_only = client.query_logs_v1(
        node_id="node-07",
        start_utc=t0,
        end_utc=t0 + timedelta(minutes=1),
        severities=["ERROR", "FATAL"],
    )
    assert len(err_only) == 1
    assert err_only[0]["body"] == "disk full"


def test_m1_one_day_lookback_under_two_seconds(tmp_path: Path) -> None:
    """M1 Proof: Read 1 full day of Zstd Parquet (50,000 rows, 10 nodes) filtered by node_id + lookback < 2s."""
    day_start = datetime(2026, 12, 19, 0, 0, 0, tzinfo=timezone.utc)
    rows: list[dict[str, object]] = []
    for i in range(50_000):
        ts = day_start + timedelta(seconds=(i * 15) % 86400)
        rows.append({
            "schema_version": "1.0",
            "event_time_utc": ts,
            "ingested_time_utc": ts + timedelta(seconds=2),
            "node_id": f"node-{i % 10:02d}",
            "metric_name": "system.cpu.utilization",
            "value": float((i % 100) / 100.0),
            "unit": "1",
            "attributes": [("core", str(i % 4))],
        })

    _write_v1_metrics_parquet(
        tmp_path / "telemetry" / "v1" / "metrics" / "dt=2026-12-19" / "part-day.parquet",
        rows,
    )

    client = DuckDBReadOnlyClient(tmp_path)
    t_query_start = day_start + timedelta(hours=12)
    t_query_end = t_query_start + timedelta(minutes=30)

    t0 = time.perf_counter()
    res = client.query_metrics_v1(node_id="node-07", start_utc=t_query_start, end_utc=t_query_end)
    elapsed = time.perf_counter() - t0

    assert len(res) > 0
    assert all(r["node_id"] == "node-07" for r in res)
    assert elapsed < 2.0, f"DuckDB 1-day lookback took {elapsed:.3f}s (must be < 2.0s)"

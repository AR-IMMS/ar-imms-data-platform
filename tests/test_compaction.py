from __future__ import annotations

import threading
import xml.etree.ElementTree as ET
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from storage.compaction import (
    CompactionError,
    compact_partition,
    compact_telemetry,
    discover_partition_dates,
    main as compaction_main,
)
from storage.duckdb_client import DuckDBReadOnlyClient
from storage.store import LocalFSStore, R2Config, R2Store

_S3_NS = "http://s3.amazonaws.com/doc/2006-03-01/"


def _write_metrics_part(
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


def _write_logs_part(path: Path, rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    schema = pa.schema(
        [
            pa.field("schema_version", pa.string(), nullable=False),
            pa.field("event_time_utc", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("ingested_time_utc", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("node_id", pa.string(), nullable=False),
            pa.field("severity", pa.string(), nullable=True),
            pa.field("service_name", pa.string(), nullable=True),
            pa.field("body", pa.string(), nullable=True),
            pa.field("attributes", pa.map_(pa.string(), pa.string()), nullable=True),
        ]
    )
    tbl = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(tbl, path, compression="zstd")


def _metric_row(node_id: str, metric_name: str, ts: datetime, value: float | None, **extra: object) -> dict[str, object]:
    row: dict[str, object] = {
        "schema_version": "1.0",
        "event_time_utc": ts,
        "ingested_time_utc": ts + timedelta(seconds=1),
        "node_id": node_id,
        "metric_name": metric_name,
        "value": value,
        "unit": "1",
        "attributes": [("core", "0")],
    }
    row.update(extra)
    return row


def test_compact_metrics_and_logs_local_preserves_rows_order_and_queries(tmp_path: Path) -> None:
    base = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
    m_dir = tmp_path / "telemetry" / "v1" / "metrics" / "dt=2026-12-18"
    l_dir = tmp_path / "telemetry" / "v1" / "logs" / "dt=2026-12-18"

    _write_metrics_part(
        m_dir / "part-1.parquet",
        [
            _metric_row("node-02", "system.cpu.utilization", base + timedelta(seconds=30), 0.7),
            _metric_row("node-01", "system.mem.utilization", base + timedelta(seconds=10), None),
        ],
    )
    _write_metrics_part(
        m_dir / "part-2.parquet",
        [
            _metric_row("node-01", "system.cpu.utilization", base + timedelta(seconds=20), 0.5),
            _metric_row("node-01", "system.cpu.utilization", base, 0.2),
        ],
    )
    _write_logs_part(
        l_dir / "part-1.parquet",
        [
            {
                "schema_version": "1.0",
                "event_time_utc": base + timedelta(seconds=15),
                "ingested_time_utc": base + timedelta(seconds=16),
                "node_id": "node-02",
                "severity": "ERROR",
                "service_name": "edge",
                "body": "timeout",
                "attributes": [("k", "v")],
            }
        ],
    )
    _write_logs_part(
        l_dir / "part-2.parquet",
        [
            {
                "schema_version": "1.0",
                "event_time_utc": base + timedelta(seconds=5),
                "ingested_time_utc": base + timedelta(seconds=6),
                "node_id": "node-01",
                "severity": None,
                "service_name": None,
                "body": "raw line",
                "attributes": None,
            }
        ],
    )

    client = DuckDBReadOnlyClient(tmp_path)
    before_m = client.query_metrics_v1(node_id="node-01", start_utc=base - timedelta(minutes=1), end_utc=base + timedelta(minutes=5))
    before_l = client.query_logs_v1(node_id="node-02", start_utc=base - timedelta(minutes=1), end_utc=base + timedelta(minutes=5))

    store = LocalFSStore(tmp_path)
    assert discover_partition_dates(store, signal="metrics") == ["2026-12-18"]
    assert discover_partition_dates(store, signal="logs") == ["2026-12-18"]

    res_m = compact_partition(store, signal="metrics", dt="2026-12-18")
    res_l = compact_partition(store, signal="logs", dt="2026-12-18")

    assert not res_m.skipped and res_m.input_rows == 4 and res_m.output_rows == 4 and res_m.deleted_inputs == 2
    assert not res_l.skipped and res_l.input_rows == 2 and res_l.output_rows == 2 and res_l.deleted_inputs == 2
    assert res_m.output_file is not None and res_m.output_file.split("/")[-1].startswith("compacted-")

    # Verify old part-* files removed and only compacted-*.parquet remains
    m_files = store.list_files("telemetry/v1/metrics/dt=2026-12-18")
    l_files = store.list_files("telemetry/v1/logs/dt=2026-12-18")
    assert m_files == [res_m.output_file]
    assert l_files == [res_l.output_file]

    # Verify sort order inside compacted metrics file
    tbl = pq.read_table(store.resolve(res_m.output_file))
    keys = list(zip(tbl["node_id"].to_pylist(), tbl["metric_name"].to_pylist(), tbl["event_time_utc"].to_pylist()))
    assert keys == sorted(keys)

    # Verify DuckDBReadOnlyClient returns identical rows before vs after
    after_m = client.query_metrics_v1(node_id="node-01", start_utc=base - timedelta(minutes=1), end_utc=base + timedelta(minutes=5))
    after_l = client.query_logs_v1(node_id="node-02", start_utc=base - timedelta(minutes=1), end_utc=base + timedelta(minutes=5))
    assert after_m == before_m
    assert after_l == before_l

    # Second run is idempotent skip
    res_m2 = compact_partition(store, signal="metrics", dt="2026-12-18")
    assert res_m2.skipped is True and res_m2.skip_reason == "already_compacted"


def test_compact_additive_schema_evolution_and_late_arrival(tmp_path: Path) -> None:
    base = datetime(2026, 12, 18, 1, 0, 0, tzinfo=timezone.utc)
    m_dir = tmp_path / "telemetry" / "v1" / "metrics" / "dt=2026-12-18"
    _write_metrics_part(m_dir / "part-1.parquet", [_metric_row("node-01", "cpu", base, 0.2)])
    _write_metrics_part(
        m_dir / "part-2.parquet",
        [_metric_row("node-01", "cpu", base + timedelta(seconds=15), 0.4, host_ip="10.0.0.1")],
        extra_host_ip=True,
    )

    store = LocalFSStore(tmp_path)
    res1 = compact_partition(store, signal="metrics", dt="2026-12-18")
    assert not res1.skipped and res1.output_rows == 2 and res1.output_file is not None

    tbl1 = pq.read_table(store.resolve(res1.output_file))
    assert "host_ip" in tbl1.column_names
    assert sorted(tbl1["host_ip"].to_pylist(), key=lambda x: (x is None, x or "")) == ["10.0.0.1", None]

    # Late-arriving file merged with existing compacted file
    _write_metrics_part(m_dir / "part-late.parquet", [_metric_row("node-01", "cpu", base + timedelta(seconds=30), 0.8)])
    res2 = compact_partition(store, signal="metrics", dt="2026-12-18")
    assert not res2.skipped and res2.input_rows == 3 and res2.output_rows == 3
    assert len(res2.input_files) == 2 and res2.deleted_inputs == 2

    client = DuckDBReadOnlyClient(tmp_path)
    rows = client.query_metrics_v1(node_id="node-01", start_utc=base - timedelta(minutes=1), end_utc=base + timedelta(minutes=5))
    assert len(rows) == 3
    assert [r["value"] for r in rows] == [0.2, 0.4, 0.8]
    assert "host_ip" not in rows[0]


def test_compact_safety_guards_dry_run_today_and_verify_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    today = date(2026, 12, 20)
    yesterday = date(2026, 12, 19)
    base_y = datetime(2026, 12, 19, 10, 0, 0, tzinfo=timezone.utc)
    base_t = datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc)

    y_dir = tmp_path / "telemetry" / "v1" / "metrics" / f"dt={yesterday.isoformat()}"
    t_dir = tmp_path / "telemetry" / "v1" / "metrics" / f"dt={today.isoformat()}"
    _write_metrics_part(y_dir / "part-1.parquet", [_metric_row("node-01", "cpu", base_y, 0.1)])
    _write_metrics_part(y_dir / "part-2.parquet", [_metric_row("node-01", "cpu", base_y + timedelta(seconds=15), 0.2)])
    _write_metrics_part(t_dir / "part-1.parquet", [_metric_row("node-01", "cpu", base_t, 0.3)])
    _write_metrics_part(t_dir / "part-2.parquet", [_metric_row("node-01", "cpu", base_t + timedelta(seconds=15), 0.4)])

    store = LocalFSStore(tmp_path)

    # Open today partition rejected when passed explicitly without allow_today
    with pytest.raises(ValueError, match="open/future partition"):
        compact_telemetry(store, signals=["metrics"], dates=[today.isoformat()], today_utc=today)

    # Auto-discovery skips today and dry-run does not modify files
    dry = compact_telemetry(store, signals=["metrics"], dry_run=True, today_utc=today)
    assert len(dry) == 1 and dry[0].dt == yesterday.isoformat() and dry[0].skip_reason == "dry_run"
    assert len(store.list_files(f"telemetry/v1/metrics/dt={yesterday.isoformat()}")) == 2

    # Simulated head_size mismatch aborts BEFORE deleting any source file
    monkeypatch.setattr(store, "head_size", lambda _rel: 1)
    with pytest.raises(CompactionError, match="upload verification failed"):
        compact_partition(store, signal="metrics", dt=yesterday.isoformat())
    remaining = store.list_files(f"telemetry/v1/metrics/dt={yesterday.isoformat()}")
    assert any(p.endswith("part-1.parquet") for p in remaining)
    assert any(p.endswith("part-2.parquet") for p in remaining)


def test_compact_reduces_size_across_multiple_parts(tmp_path: Path) -> None:
    day_start = datetime(2026, 12, 17, 0, 0, 0, tzinfo=timezone.utc)
    m_dir = tmp_path / "telemetry" / "v1" / "metrics" / "dt=2026-12-17"
    for part in range(6):
        rows = [
            _metric_row(
                f"node-{i % 10:02d}",
                f"system.metric.{i % 5}",
                day_start + timedelta(seconds=part * 3600 + i),
                float(i % 100) / 100.0,
            )
            for i in range(4_000)
        ]
        _write_metrics_part(m_dir / f"part-{part}.parquet", rows)

    store = LocalFSStore(tmp_path)
    res = compact_partition(store, signal="metrics", dt="2026-12-17")
    assert not res.skipped
    assert res.input_rows == 24_000 and res.output_rows == 24_000
    assert res.output_bytes < res.input_bytes
    assert res.deleted_inputs == 6


def test_compact_cli_local_json(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    base = datetime(2026, 12, 15, 0, 0, 0, tzinfo=timezone.utc)
    m_dir = tmp_path / "telemetry" / "v1" / "metrics" / "dt=2026-12-15"
    _write_metrics_part(m_dir / "part-1.parquet", [_metric_row("node-01", "cpu", base, 0.1)])
    _write_metrics_part(m_dir / "part-2.parquet", [_metric_row("node-01", "cpu", base + timedelta(seconds=15), 0.2)])

    rc = compaction_main(["--mode", "local", "--data-root", str(tmp_path), "--dry-run", "--json"])
    assert rc == 0
    out = capsys.readouterr().out
    assert '"skip_reason": "dry_run"' in out
    assert '"dt": "2026-12-15"' in out


def test_compact_r2_store_end_to_end_fake_s3(tmp_path: Path) -> None:
    bucket = "ar-imms-r2-test"
    objects: dict[str, bytes] = {}
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

        def _parse(self) -> tuple[str, dict[str, list[str]]]:
            parts = urlsplit(self.path)
            key = unquote(parts.path[len(f"/{bucket}"):].lstrip("/"))
            return key, parse_qs(parts.query)

        def _send_data(self, data: bytes) -> None:
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                spec = rng[len("bytes="):].split(",", 1)[0].strip()
                s_str, e_str = spec.split("-", 1)
                start = int(s_str) if s_str else max(0, len(data) - int(e_str))
                end = int(e_str) if (s_str and e_str) else len(data) - 1
                end = min(end, len(data) - 1)
                chunk = data[start:end + 1]
                self.send_response(206)
                self.send_header("Content-Length", str(len(chunk)))
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                self.send_header("Accept-Ranges", "bytes")
                self.end_headers()
                self.wfile.write(chunk)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()
            self.wfile.write(data)

        def do_PUT(self) -> None:  # noqa: N802
            key, _ = self._parse()
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            with lock:
                objects[key] = body
            self.send_response(200)
            self.end_headers()

        def do_HEAD(self) -> None:  # noqa: N802
            key, _ = self._parse()
            with lock:
                data = objects.get(key)
            if data is None:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()

        def do_GET(self) -> None:  # noqa: N802
            key, query = self._parse()
            if query.get("list-type") == ["2"]:
                prefix = query.get("prefix", [""])[0]
                with lock:
                    matched = sorted((k, len(v)) for k, v in objects.items() if k.startswith(prefix))
                root = ET.Element(f"{{{_S3_NS}}}ListBucketResult")
                ET.SubElement(root, f"{{{_S3_NS}}}IsTruncated").text = "false"
                for obj_key, obj_size in matched:
                    c = ET.SubElement(root, f"{{{_S3_NS}}}Contents")
                    ET.SubElement(c, f"{{{_S3_NS}}}Key").text = obj_key
                    ET.SubElement(c, f"{{{_S3_NS}}}Size").text = str(obj_size)
                payload = ET.tostring(root, encoding="utf-8", xml_declaration=True)
                self.send_response(200)
                self.send_header("Content-Type", "application/xml")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return
            with lock:
                data = objects.get(key)
            if data is None:
                self.send_response(404)
                self.end_headers()
                return
            self._send_data(data)

        def do_DELETE(self) -> None:  # noqa: N802
            key, _ = self._parse()
            with lock:
                objects.pop(key, None)
            self.send_response(204)
            self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    host, port = server.server_address
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        endpoint = f"http://{host}:{port}"
        store = R2Store(
            R2Config(
                endpoint=endpoint,
                bucket=bucket,
                access_key_id="ak",
                secret_access_key="sk",
                prefix="",
            )
        )
        base = datetime(2026, 12, 16, 0, 0, 0, tzinfo=timezone.utc)
        p1 = tmp_path / "p1.parquet"
        p2 = tmp_path / "p2.parquet"
        _write_metrics_part(p1, [_metric_row("node-01", "cpu", base, 0.25)])
        _write_metrics_part(p2, [_metric_row("node-01", "cpu", base + timedelta(seconds=15), 0.75)])

        store.write_file_atomic("telemetry/v1/metrics/dt=2026-12-16/part-1.parquet", p1)
        store.write_file_atomic("telemetry/v1/metrics/dt=2026-12-16/part-2.parquet", p2)

        res = compact_partition(store, signal="metrics", dt="2026-12-16")
        assert not res.skipped
        assert res.input_rows == 2 and res.output_rows == 2
        assert res.deleted_inputs == 2
        assert store.list_files("telemetry/v1/metrics/dt=2026-12-16/") == [res.output_file]

        reader = DuckDBReadOnlyClient(r2_config=store.cfg)
        rows = reader.query_metrics_v1(
            node_id="node-01",
            start_utc=base,
            end_utc=base + timedelta(minutes=5),
        )
        assert [r["value"] for r in rows] == [0.25, 0.75]
    finally:
        server.shutdown()
        server.server_close()

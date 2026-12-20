from __future__ import annotations

import hashlib
import threading
import xml.etree.ElementTree as ET
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

import pytest

from storage.store import InvalidPathError, NotFoundError, R2Config, R2Store, StoredObject

_S3_NS = "http://s3.amazonaws.com/doc/2006-03-01/"


class _FakeS3State:
    def __init__(self, bucket: str, page_size: int = 2) -> None:
        self.bucket = bucket
        self.page_size = page_size
        self.objects: dict[str, bytes] = {}
        self.requests: list[dict[str, Any]] = []
        self.lock = threading.Lock()


def _make_handler(state: _FakeS3State) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

        def _parse_target(self) -> tuple[str, str, dict[str, list[str]]]:
            parts = urlsplit(self.path)
            raw_path = parts.path
            prefix = f"/{state.bucket}"
            assert raw_path == prefix or raw_path.startswith(f"{prefix}/"), f"bad bucket path: {raw_path}"
            key = unquote(raw_path[len(prefix):].lstrip("/"))
            return raw_path, key, parse_qs(parts.query)

        def _record(self, method: str, raw_path: str, key: str, query: dict[str, list[str]]) -> None:
            auth = self.headers.get("Authorization", "")
            assert auth.startswith("AWS4-HMAC-SHA256 "), f"missing SigV4 auth: {auth}"
            assert "SignedHeaders=host;x-amz-content-sha256;x-amz-date" in auth
            assert self.headers.get("x-amz-date")
            assert self.headers.get("x-amz-content-sha256")
            with state.lock:
                state.requests.append(
                    {
                        "method": method,
                        "raw_path": raw_path,
                        "key": key,
                        "query": query,
                        "amz_sha256": self.headers.get("x-amz-content-sha256"),
                    }
                )

        def _send_range_or_full(self, data: bytes, *, send_body: bool) -> None:
            rng = self.headers.get("Range")
            if rng and rng.startswith("bytes="):
                spec = rng[len("bytes="):].split(",", 1)[0].strip()
                start_s, end_s = spec.split("-", 1)
                start = int(start_s) if start_s else max(0, len(data) - int(end_s))
                end = int(end_s) if (start_s and end_s) else len(data) - 1
                end = min(end, len(data) - 1)
                chunk = data[start:end + 1]
                self.send_response(206)
                self.send_header("Content-Length", str(len(chunk)))
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                self.send_header("Accept-Ranges", "bytes")
                self.end_headers()
                if send_body:
                    self.wfile.write(chunk)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()
            if send_body:
                self.wfile.write(data)

        def do_PUT(self) -> None:  # noqa: N802
            raw_path, key, query = self._parse_target()
            self._record("PUT", raw_path, key, query)
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            assert hashlib.sha256(body).hexdigest() == self.headers.get("x-amz-content-sha256")
            with state.lock:
                state.objects[key] = body
            self.send_response(200)
            self.end_headers()

        def do_HEAD(self) -> None:  # noqa: N802
            raw_path, key, query = self._parse_target()
            self._record("HEAD", raw_path, key, query)
            with state.lock:
                data = state.objects.get(key)
            if data is None:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()

        def do_GET(self) -> None:  # noqa: N802
            raw_path, key, query = self._parse_target()
            self._record("GET", raw_path, key, query)
            if query.get("list-type") == ["2"]:
                prefix = query.get("prefix", [""])[0]
                start_idx = int(query.get("continuation-token", ["0"])[0])
                with state.lock:
                    matched = sorted(
                        (k, len(v)) for k, v in state.objects.items() if k.startswith(prefix)
                    )
                page = matched[start_idx:start_idx + state.page_size]
                has_more = (start_idx + state.page_size) < len(matched)

                root = ET.Element(f"{{{_S3_NS}}}ListBucketResult")
                ET.SubElement(root, f"{{{_S3_NS}}}IsTruncated").text = "true" if has_more else "false"
                if has_more:
                    ET.SubElement(root, f"{{{_S3_NS}}}NextContinuationToken").text = str(start_idx + state.page_size)
                for obj_key, obj_size in page:
                    contents = ET.SubElement(root, f"{{{_S3_NS}}}Contents")
                    ET.SubElement(contents, f"{{{_S3_NS}}}Key").text = obj_key
                    ET.SubElement(contents, f"{{{_S3_NS}}}Size").text = str(obj_size)
                payload = ET.tostring(root, encoding="utf-8", xml_declaration=True)
                self.send_response(200)
                self.send_header("Content-Type", "application/xml")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                return

            with state.lock:
                data = state.objects.get(key)
            if data is None:
                self.send_response(404)
                self.end_headers()
                return
            self._send_range_or_full(data, send_body=True)

        def do_DELETE(self) -> None:  # noqa: N802
            raw_path, key, query = self._parse_target()
            self._record("DELETE", raw_path, key, query)
            with state.lock:
                state.objects.pop(key, None)
            self.send_response(204)
            self.end_headers()

    return Handler


@pytest.fixture()
def fake_r2() -> tuple[_FakeS3State, str]:
    state = _FakeS3State(bucket="ar-imms-test", page_size=2)
    server = ThreadingHTTPServer(("127.0.0.1", 0), _make_handler(state))
    host, port = server.server_address
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield state, f"http://{host}:{port}"
    finally:
        server.shutdown()
        server.server_close()


def test_r2_store_crud_pagination_encoding_and_prefix(
    fake_r2: tuple[_FakeS3State, str], tmp_path: Path
) -> None:
    state, endpoint = fake_r2
    store = R2Store(
        R2Config(
            endpoint=endpoint,
            bucket="ar-imms-test",
            access_key_id="test-ak",
            secret_access_key="test-sk",
            prefix="env-a",
        )
    )

    p1 = "telemetry/v1/metrics/dt=2026-12-19/part-1.parquet"
    p2 = "telemetry/v1/metrics/dt=2026-12-19/part-2.parquet"
    p3 = "telemetry/v1/metrics/dt=2026-12-19/part-3.parquet"
    tmp_hidden = "telemetry/v1/metrics/dt=2026-12-19/.part-4.tmp-deadbeef"

    sha1 = store.write_atomic(p1, b"hello-1")
    assert sha1 == hashlib.sha256(b"hello-1").hexdigest()

    src = tmp_path / "part-2.parquet"
    src.write_bytes(b"streamed-payload-2")
    ref = store.write_file_atomic(p2, src)
    assert ref.path == p2
    assert ref.size_bytes == len(b"streamed-payload-2")
    assert ref.sha256 == hashlib.sha256(b"streamed-payload-2").hexdigest()

    store.write_atomic(p3, b"third")
    store.write_atomic(tmp_hidden, b"ignore-me")

    # Verify percent-encoding of '=' in dt=2026-12-19 for SigV4 canonical URI
    put_req = next(r for r in state.requests if r["method"] == "PUT" and r["key"].endswith("part-1.parquet"))
    assert "dt%3D2026-12-19" in put_req["raw_path"]
    assert put_req["key"] == f"env-a/{p1}"

    assert store.exists(p1) is True
    assert store.head_size(p2) == len(b"streamed-payload-2")
    assert store.exists("missing.parquet") is False
    assert store.head_size("missing.parquet") is None
    assert store.read_bytes(p1) == b"hello-1"

    with pytest.raises(NotFoundError):
        store.read_bytes("missing.parquet")

    # Paginated list_objects strips prefix and filters temp files
    objs = store.list_objects("telemetry/v1/metrics/dt=2026-12-19/")
    assert objs == [
        StoredObject(path=p1, size_bytes=7),
        StoredObject(path=p2, size_bytes=len(b"streamed-payload-2")),
        StoredObject(path=p3, size_bytes=5),
    ]
    assert store.list_files("telemetry/v1/metrics/dt=2026-12-19/") == [p1, p2, p3]

    # Delete existing + idempotent delete on missing object
    store.delete(p1)
    assert store.exists(p1) is False
    store.delete(p1)

    for bad in ["../escape", "/abs/path", "\\abs\\win", "C:\\drive\\x"]:
        with pytest.raises(InvalidPathError):
            store.write_atomic(bad, b"x")

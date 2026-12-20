from __future__ import annotations

import hashlib
import hmac
import http.client
import os
import secrets
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Callable, Protocol
from urllib.parse import quote, urlsplit

_STREAM_CHUNK_BYTES = 1024 * 1024
_S3_REGION = "auto"
_S3_SERVICE = "s3"
_EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


class StoreError(Exception):
    """Base error for storage operations."""


class NotFoundError(StoreError):
    """Raised when an object does not exist in Store."""


class InvalidPathError(StoreError):
    """Raised when a relative path fails traversal validation."""


def is_temp_filename(name: str) -> bool:
    return name.startswith(".") and ".tmp-" in name


def _validate_rel_path(rel_path: str, *, allow_empty: bool = False) -> str:
    if not rel_path:
        if allow_empty:
            return ""
        raise InvalidPathError(f"invalid relative path: {rel_path!r}")
    if rel_path.startswith("/") or rel_path.startswith("\\"):
        raise InvalidPathError(f"invalid relative path: {rel_path!r}")
    posix = PurePosixPath(rel_path.replace("\\", "/"))
    if posix.is_absolute() or ".." in posix.parts:
        raise InvalidPathError(f"path traversal rejected: {rel_path!r}")
    if len(posix.parts) > 0 and ":" in posix.parts[0]:
        raise InvalidPathError(f"drive path rejected: {rel_path!r}")
    normalized = posix.as_posix()
    if normalized == ".":
        if allow_empty:
            return ""
        raise InvalidPathError(f"invalid relative path: {rel_path!r}")
    return normalized


@dataclass(frozen=True)
class StoredObject:
    path: str
    size_bytes: int


@dataclass(frozen=True)
class ArtifactRef:
    path: str
    sha256: str
    size_bytes: int

    def to_dict(self) -> dict[str, object]:
        return {"path": self.path, "sha256": self.sha256, "size_bytes": self.size_bytes}

    @classmethod
    def from_dict(cls, d: dict[str, object]) -> ArtifactRef:
        return cls(
            path=str(d["path"]),
            sha256=str(d["sha256"]),
            size_bytes=int(d["size_bytes"]),  # type: ignore[arg-type]
        )


class Store(Protocol):
    def read_bytes(self, rel_path: str) -> bytes: ...
    def write_atomic(self, rel_path: str, data: bytes) -> str: ...
    def write_file_atomic(self, rel_path: str, src_path: Path) -> ArtifactRef: ...
    def exists(self, rel_path: str) -> bool: ...
    def head_size(self, rel_path: str) -> int | None: ...
    def list_objects(self, prefix: str = "") -> list[StoredObject]: ...
    def list_files(self, prefix: str = "") -> list[str]: ...
    def delete(self, rel_path: str) -> None: ...


class LocalFSStore:
    """Local filesystem Store matching Go's LocalFS atomic write and safety rules."""

    def __init__(
        self,
        root_dir: Path | str,
        before_rename_hook: Callable[[Path, Path], None] | None = None,
    ) -> None:
        if not str(root_dir).strip():
            raise ValueError("root_dir is required")
        self.root_abs = Path(root_dir).resolve()
        self.root_abs.mkdir(parents=True, exist_ok=True)
        self.before_rename_hook = before_rename_hook

    def resolve(self, rel_path: str) -> Path:
        normalized = _validate_rel_path(rel_path)
        full = (self.root_abs / Path(*PurePosixPath(normalized).parts)).resolve()
        try:
            full.relative_to(self.root_abs)
        except ValueError as exc:
            raise InvalidPathError(f"path escapes root: {rel_path!r}") from exc
        return full

    def read_bytes(self, rel_path: str) -> bytes:
        full = self.resolve(rel_path)
        try:
            return full.read_bytes()
        except FileNotFoundError as exc:
            raise NotFoundError(f"object not found: {rel_path}") from exc

    def write_atomic(self, rel_path: str, data: bytes) -> str:
        full = self.resolve(rel_path)
        full.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = full.parent / f".{full.name}.tmp-{secrets.token_hex(8)}"
        try:
            with open(tmp_path, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            if self.before_rename_hook is not None:
                self.before_rename_hook(tmp_path, full)
            os.replace(tmp_path, full)
        except Exception:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass
            raise
        return hashlib.sha256(data).hexdigest()

    def write_file_atomic(self, rel_path: str, src_path: Path) -> ArtifactRef:
        full = self.resolve(rel_path)
        full.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = full.parent / f".{full.name}.tmp-{secrets.token_hex(8)}"
        digest = hashlib.sha256()
        total = 0
        try:
            with open(src_path, "rb") as src, open(tmp_path, "wb") as dst:
                while chunk := src.read(_STREAM_CHUNK_BYTES):
                    dst.write(chunk)
                    digest.update(chunk)
                    total += len(chunk)
                dst.flush()
                os.fsync(dst.fileno())
            if self.before_rename_hook is not None:
                self.before_rename_hook(tmp_path, full)
            os.replace(tmp_path, full)
        except Exception:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass
            raise
        return ArtifactRef(path=_validate_rel_path(rel_path), sha256=digest.hexdigest(), size_bytes=total)

    def exists(self, rel_path: str) -> bool:
        return self.resolve(rel_path).is_file()

    def head_size(self, rel_path: str) -> int | None:
        full = self.resolve(rel_path)
        try:
            st = full.stat()
        except FileNotFoundError:
            return None
        return st.st_size if full.is_file() else None

    def list_objects(self, prefix: str = "") -> list[StoredObject]:
        norm_prefix = _validate_rel_path(prefix, allow_empty=True)
        if not norm_prefix:
            start = self.root_abs
        else:
            start = self.resolve(norm_prefix)
        if not start.exists():
            return []
        if start.is_file():
            if is_temp_filename(start.name):
                return []
            return [StoredObject(path=start.relative_to(self.root_abs).as_posix(), size_bytes=start.stat().st_size)]
        out: list[StoredObject] = []
        for p in start.rglob("*"):
            if p.is_file() and not is_temp_filename(p.name):
                out.append(StoredObject(path=p.relative_to(self.root_abs).as_posix(), size_bytes=p.stat().st_size))
        out.sort(key=lambda obj: obj.path)
        return out

    def list_files(self, prefix: str = "") -> list[str]:
        return [obj.path for obj in self.list_objects(prefix)]

    def delete(self, rel_path: str) -> None:
        full = self.resolve(rel_path)
        try:
            full.unlink()
        except FileNotFoundError:
            pass


@dataclass(frozen=True)
class R2Config:
    """Configuration for Cloudflare R2 (S3-compatible) object store."""

    endpoint: str
    bucket: str
    access_key_id: str
    secret_access_key: str
    prefix: str = ""


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _sigv4_signing_key(secret_key: str, date_stamp: str, region: str, service: str) -> bytes:
    k_date = _hmac_sha256(f"AWS4{secret_key}".encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, service)
    return _hmac_sha256(k_service, "aws4_request")


def _file_sha256_and_size(path: Path) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    with open(path, "rb") as f:
        while chunk := f.read(_STREAM_CHUNK_BYTES):
            digest.update(chunk)
            size += len(chunk)
    return digest.hexdigest(), size


def _xml_local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


class R2Store:
    """Zero-dependency Cloudflare R2 Store using AWS SigV4 over stdlib http.client."""

    def __init__(self, cfg: R2Config, *, timeout_seconds: float = 120.0) -> None:
        if not cfg.endpoint.strip() or not cfg.bucket.strip():
            raise ValueError("R2 endpoint and bucket are required")
        if not cfg.access_key_id.strip() or not cfg.secret_access_key.strip():
            raise ValueError("R2 access_key_id and secret_access_key are required")

        parsed = urlsplit(cfg.endpoint.strip())
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError(f"invalid R2 endpoint URL: {cfg.endpoint!r}")

        self.cfg = cfg
        self.timeout_seconds = timeout_seconds
        self._scheme = parsed.scheme
        self._hostname = parsed.hostname
        self._port = parsed.port
        self._base_path = parsed.path.rstrip("/")
        self._prefix = _validate_rel_path(cfg.prefix.strip("/"), allow_empty=True)

        default_port = 443 if self._scheme == "https" else 80
        host_fmt = f"[{self._hostname}]" if ":" in self._hostname else self._hostname
        if self._port is not None and self._port != default_port:
            self._host_header = f"{host_fmt}:{self._port}"
        else:
            self._host_header = host_fmt

    def object_key(self, rel_path: str) -> str:
        norm = _validate_rel_path(rel_path)
        return f"{self._prefix}/{norm}" if self._prefix else norm

    def s3_uri(self, rel_path: str) -> str:
        return f"s3://{self.cfg.bucket}/{self.object_key(rel_path)}"

    def _prefix_key(self, prefix: str) -> str:
        trailing = prefix.endswith("/")
        norm = _validate_rel_path(prefix.rstrip("/"), allow_empty=True)
        if self._prefix and norm:
            key = f"{self._prefix}/{norm}"
        else:
            key = self._prefix or norm
        if trailing and key:
            return f"{key}/"
        return key

    def _canonical_uri(self, key: str | None = None) -> str:
        raw = f"{self._base_path}/{self.cfg.bucket}"
        if key:
            raw = f"{raw}/{key}"
        return quote(raw, safe="/-_.~")

    def _signed_headers(
        self,
        method: str,
        canonical_uri: str,
        canonical_query: str,
        payload_hash: str,
        *,
        content_length: int | None = None,
        content_type: str | None = None,
    ) -> dict[str, str]:
        now = datetime.now(timezone.utc)
        amz_date = now.strftime("%Y%m%dT%H%M%SZ")
        date_stamp = now.strftime("%Y%m%d")

        canonical_headers = (
            f"host:{self._host_header}\n"
            f"x-amz-content-sha256:{payload_hash}\n"
            f"x-amz-date:{amz_date}\n"
        )
        signed_header_names = "host;x-amz-content-sha256;x-amz-date"
        canonical_request = "\n".join(
            [
                method,
                canonical_uri,
                canonical_query,
                canonical_headers,
                signed_header_names,
                payload_hash,
            ]
        )
        credential_scope = f"{date_stamp}/{_S3_REGION}/{_S3_SERVICE}/aws4_request"
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                amz_date,
                credential_scope,
                hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
            ]
        )
        signing_key = _sigv4_signing_key(self.cfg.secret_access_key, date_stamp, _S3_REGION, _S3_SERVICE)
        signature = hmac.new(signing_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
        auth_header = (
            f"AWS4-HMAC-SHA256 Credential={self.cfg.access_key_id}/{credential_scope}, "
            f"SignedHeaders={signed_header_names}, Signature={signature}"
        )

        headers = {
            "Host": self._host_header,
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amz_date,
            "Authorization": auth_header,
        }
        if content_length is not None:
            headers["Content-Length"] = str(content_length)
        if content_type is not None:
            headers["Content-Type"] = content_type
        return headers

    def _connect(self) -> http.client.HTTPConnection:
        if self._scheme == "https":
            return http.client.HTTPSConnection(self._hostname, self._port, timeout=self.timeout_seconds)
        return http.client.HTTPConnection(self._hostname, self._port, timeout=self.timeout_seconds)

    def _request(
        self,
        method: str,
        *,
        key: str | None = None,
        query: dict[str, str] | None = None,
        body: bytes | None = None,
        payload_hash: str | None = None,
        content_type: str | None = None,
    ) -> tuple[int, dict[str, str], bytes]:
        canonical_uri = self._canonical_uri(key)
        canonical_query = ""
        if query:
            parts = sorted(
                (quote(k, safe="-_.~"), quote(v, safe="-_.~"))
                for k, v in query.items()
            )
            canonical_query = "&".join(f"{k}={v}" for k, v in parts)
        target = f"{canonical_uri}?{canonical_query}" if canonical_query else canonical_uri

        if body is None:
            eff_hash = payload_hash or _EMPTY_SHA256
            content_length = None
        else:
            eff_hash = payload_hash or hashlib.sha256(body).hexdigest()
            content_length = len(body)

        headers = self._signed_headers(
            method,
            canonical_uri,
            canonical_query,
            eff_hash,
            content_length=content_length,
            content_type=content_type,
        )
        conn = self._connect()
        try:
            conn.request(method, target, body=body, headers=headers)
            resp = conn.getresponse()
            resp_body = resp.read()
            resp_headers = {k.lower(): v for k, v in resp.getheaders()}
            return resp.status, resp_headers, resp_body
        except OSError as exc:
            raise StoreError(f"R2 {method} {canonical_uri} failed: {exc}") from exc
        finally:
            conn.close()

    def _put_file_stream(self, key: str, src_path: Path, payload_hash: str, size: int) -> None:
        canonical_uri = self._canonical_uri(key)
        headers = self._signed_headers(
            "PUT",
            canonical_uri,
            "",
            payload_hash,
            content_length=size,
            content_type="application/octet-stream",
        )
        conn = self._connect()
        try:
            conn.putrequest("PUT", canonical_uri, skip_host=True, skip_accept_encoding=True)
            for name, value in headers.items():
                conn.putheader(name, value)
            conn.endheaders()
            with open(src_path, "rb") as f:
                while chunk := f.read(_STREAM_CHUNK_BYTES):
                    conn.send(chunk)
            resp = conn.getresponse()
            resp_body = resp.read()
            if resp.status not in (200, 201, 204):
                raise StoreError(
                    f"R2 PUT {key} failed with status {resp.status}: {resp_body[:256].decode('utf-8', errors='replace')}"
                )
        except OSError as exc:
            raise StoreError(f"R2 PUT {key} stream failed: {exc}") from exc
        finally:
            conn.close()

    def read_bytes(self, rel_path: str) -> bytes:
        key = self.object_key(rel_path)
        status, _, body = self._request("GET", key=key)
        if status == 404:
            raise NotFoundError(f"object not found: {rel_path}")
        if status != 200:
            raise StoreError(
                f"R2 GET {key} failed with status {status}: {body[:256].decode('utf-8', errors='replace')}"
            )
        return body

    def write_atomic(self, rel_path: str, data: bytes) -> str:
        key = self.object_key(rel_path)
        sha = hashlib.sha256(data).hexdigest()
        status, _, body = self._request(
            "PUT",
            key=key,
            body=data,
            payload_hash=sha,
            content_type="application/octet-stream",
        )
        if status not in (200, 201, 204):
            raise StoreError(
                f"R2 PUT {key} failed with status {status}: {body[:256].decode('utf-8', errors='replace')}"
            )
        return sha

    def write_file_atomic(self, rel_path: str, src_path: Path) -> ArtifactRef:
        norm = _validate_rel_path(rel_path)
        key = self.object_key(norm)
        sha, size = _file_sha256_and_size(src_path)
        self._put_file_stream(key, src_path, sha, size)
        return ArtifactRef(path=norm, sha256=sha, size_bytes=size)

    def head_size(self, rel_path: str) -> int | None:
        key = self.object_key(rel_path)
        status, headers, _ = self._request("HEAD", key=key)
        if status == 404:
            return None
        if status != 200:
            raise StoreError(f"R2 HEAD {key} failed with status {status}")
        raw_len = headers.get("content-length")
        if raw_len is None:
            return None
        return int(raw_len)

    def exists(self, rel_path: str) -> bool:
        key = self.object_key(rel_path)
        status, _, _ = self._request("HEAD", key=key)
        if status == 404:
            return False
        if status == 200:
            return True
        raise StoreError(f"R2 HEAD {key} failed with status {status}")

    def list_objects(self, prefix: str = "") -> list[StoredObject]:
        full_prefix = self._prefix_key(prefix)
        strip_prefix = f"{self._prefix}/" if self._prefix else ""
        token: str | None = None
        out: list[StoredObject] = []

        while True:
            query: dict[str, str] = {"list-type": "2"}
            if full_prefix:
                query["prefix"] = full_prefix
            if token is not None:
                query["continuation-token"] = token

            status, _, body = self._request("GET", query=query)
            if status != 200:
                raise StoreError(
                    f"R2 LIST prefix={full_prefix!r} failed with status {status}: "
                    f"{body[:256].decode('utf-8', errors='replace')}"
                )
            try:
                root = ET.fromstring(body)
            except ET.ParseError as exc:
                raise StoreError(f"R2 LIST returned invalid XML: {exc}") from exc

            is_truncated = False
            next_token: str | None = None
            for child in root:
                tag = _xml_local_name(child.tag)
                if tag == "IsTruncated" and child.text:
                    is_truncated = child.text.strip().lower() == "true"
                elif tag == "NextContinuationToken" and child.text:
                    next_token = child.text.strip()
                elif tag == "Contents":
                    key_text: str | None = None
                    size_val = 0
                    for elem in child:
                        etag = _xml_local_name(elem.tag)
                        if etag == "Key" and elem.text:
                            key_text = elem.text
                        elif etag == "Size" and elem.text:
                            size_val = int(elem.text.strip())
                    if not key_text:
                        continue
                    rel = key_text
                    if strip_prefix and rel.startswith(strip_prefix):
                        rel = rel[len(strip_prefix):]
                    name = rel.rsplit("/", 1)[-1]
                    if is_temp_filename(name):
                        continue
                    out.append(StoredObject(path=rel, size_bytes=size_val))

            if not is_truncated or not next_token:
                break
            token = next_token

        out.sort(key=lambda obj: obj.path)
        return out

    def list_files(self, prefix: str = "") -> list[str]:
        return [obj.path for obj in self.list_objects(prefix)]

    def delete(self, rel_path: str) -> None:
        key = self.object_key(rel_path)
        status, _, body = self._request("DELETE", key=key)
        if status in (200, 204, 404):
            return
        raise StoreError(
            f"R2 DELETE {key} failed with status {status}: {body[:256].decode('utf-8', errors='replace')}"
        )

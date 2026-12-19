from __future__ import annotations

import hashlib
import os
import secrets
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Callable, Protocol


class StoreError(Exception):
    """Base error for storage operations."""


class NotFoundError(StoreError):
    """Raised when an object does not exist in Store."""


class InvalidPathError(StoreError):
    """Raised when a relative path fails traversal validation."""


def is_temp_filename(name: str) -> bool:
    return name.startswith(".") and ".tmp-" in name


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
    def exists(self, rel_path: str) -> bool: ...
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
        if not rel_path or rel_path.startswith("/") or rel_path.startswith("\\"):
            raise InvalidPathError(f"invalid relative path: {rel_path!r}")
        posix = PurePosixPath(rel_path.replace("\\", "/"))
        if posix.is_absolute() or ".." in posix.parts:
            raise InvalidPathError(f"path traversal rejected: {rel_path!r}")
        if len(posix.parts) > 0 and ":" in posix.parts[0]:
            raise InvalidPathError(f"drive path rejected: {rel_path!r}")
        full = (self.root_abs / Path(*posix.parts)).resolve()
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

    def exists(self, rel_path: str) -> bool:
        full = self.resolve(rel_path)
        return full.is_file()

    def list_files(self, prefix: str = "") -> list[str]:
        if not prefix or prefix == ".":
            start = self.root_abs
        else:
            start = self.resolve(prefix)
        if not start.exists():
            return []
        out: list[str] = []
        for p in start.rglob("*"):
            if p.is_file() and not is_temp_filename(p.name):
                out.append(p.relative_to(self.root_abs).as_posix())
        out.sort()
        return out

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


class R2Store:
    """Cloudflare R2 Store skeleton (Phase B will wire boto3/s3fs transport)."""

    def __init__(self, cfg: R2Config) -> None:
        if not cfg.endpoint or not cfg.bucket:
            raise ValueError("R2 endpoint and bucket are required")
        self.cfg = cfg

    def read_bytes(self, rel_path: str) -> bytes:
        raise NotImplementedError("R2Store transport will be wired in Phase B")

    def write_atomic(self, rel_path: str, data: bytes) -> str:
        raise NotImplementedError("R2Store transport will be wired in Phase B")

    def exists(self, rel_path: str) -> bool:
        raise NotImplementedError("R2Store transport will be wired in Phase B")

    def list_files(self, prefix: str = "") -> list[str]:
        raise NotImplementedError("R2Store transport will be wired in Phase B")

    def delete(self, rel_path: str) -> None:
        raise NotImplementedError("R2Store transport will be wired in Phase B")

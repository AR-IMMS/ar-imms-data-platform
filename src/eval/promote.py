"""Immutable ReleaseManifestV1 publishing, alias promotion, and instant rollback."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Literal

from contracts.v1 import ReleaseManifestV1 as ReleaseManifest
from storage.store import Store

ReleaseAlias = Literal["production", "shadow", "canary"]


def build_release_manifest(
    *,
    release_id: str,
    feature_set_hash: str,
    eval_metrics: dict[str, float],
    alias: ReleaseAlias = "shadow",
    model_uri: str | None = None,
    qdrant_snapshot_id: str | None = None,
) -> ReleaseManifest:
    """Build an immutable ReleaseManifestV1 for R2/LocalFS serving promotion."""
    return ReleaseManifest(
        release_id=release_id,
        alias=alias,
        feature_set_hash=feature_set_hash,
        model_uri=model_uri,
        qdrant_snapshot_id=qdrant_snapshot_id,
        eval_metrics=eval_metrics,
        created_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    )


def _release_manifest_path(release_id: str) -> str:
    return f"releases/v1/{release_id}/manifest.json"


def _alias_pointer_path(alias: ReleaseAlias) -> str:
    return f"releases/v1/aliases/{alias}.json"


def publish_release_manifest(store: Store, manifest: ReleaseManifest) -> str:
    """Persist an immutable ReleaseManifestV1 (refuses overwriting a different release)."""
    path = _release_manifest_path(manifest.release_id)
    payload = json.dumps(manifest.model_dump(by_alias=True), indent=2, sort_keys=True).encode(
        "utf-8"
    )
    if store.exists(path):
        existing = store.read_bytes(path)
        if existing != payload:
            raise ValueError(
                f"Refusing to overwrite immutable release manifest at {path!r}"
            )
        return path
    store.write_atomic(path, payload)
    return path


def promote_release(
    store: Store,
    manifest: ReleaseManifest,
    target_alias: ReleaseAlias = "production",
) -> dict[str, str]:
    """Publish immutable manifest (if new) and atomically point ``target_alias`` to it."""
    manifest_path = publish_release_manifest(store, manifest)
    pointer = {
        "alias": target_alias,
        "release_id": manifest.release_id,
        "manifest_path": manifest_path,
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    alias_path = _alias_pointer_path(target_alias)
    store.write_atomic(alias_path, json.dumps(pointer, indent=2, sort_keys=True).encode("utf-8"))
    return pointer


def rollback_release(
    store: Store,
    alias: ReleaseAlias,
    target_release_id: str,
) -> dict[str, str]:
    """Atomically repoint ``alias`` back to an already-published immutable release."""
    manifest_path = _release_manifest_path(target_release_id)
    if not store.exists(manifest_path):
        raise FileNotFoundError(
            f"Cannot rollback alias {alias!r}: release {target_release_id!r} not found"
        )
    pointer = {
        "alias": alias,
        "release_id": target_release_id,
        "manifest_path": manifest_path,
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    alias_path = _alias_pointer_path(alias)
    store.write_atomic(alias_path, json.dumps(pointer, indent=2, sort_keys=True).encode("utf-8"))
    return pointer


def resolve_release(store: Store, alias: ReleaseAlias = "production") -> ReleaseManifest:
    """Resolve the active immutable ReleaseManifestV1 referenced by ``alias``."""
    pointer = json.loads(store.read_bytes(_alias_pointer_path(alias)).decode("utf-8"))
    raw_manifest = json.loads(store.read_bytes(str(pointer["manifest_path"])).decode("utf-8"))
    return ReleaseManifest.model_validate(raw_manifest)

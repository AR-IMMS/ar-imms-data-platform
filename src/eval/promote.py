from __future__ import annotations

from datetime import datetime, timezone

from contracts.v1 import ReleaseManifestV1 as ReleaseManifest


def build_release_manifest(
    *,
    release_id: str,
    feature_set_hash: str,
    eval_metrics: dict[str, float],
    alias: str = "shadow",
    model_uri: str | None = None,
) -> ReleaseManifest:
    """Build an immutable ReleaseManifest for R2/serving promotion."""
    return ReleaseManifest(
        release_id=release_id,
        alias=alias,  # type: ignore[arg-type]
        feature_set_hash=feature_set_hash,
        model_uri=model_uri,
        eval_metrics=eval_metrics,
        created_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    )

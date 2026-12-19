from __future__ import annotations

from pathlib import Path

from storage.config_loader import canonical_json, hash_canonical, load_bundle

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_load_bundle_all_definitions() -> None:
    defs_dir = REPO_ROOT / "definitions"
    schemas_dir = REPO_ROOT / "schemas" / "definitions"

    bundle = load_bundle(defs_dir, schemas_dir)
    assert bundle.bundle_hash
    assert len(bundle.metrics) > 0
    assert len(bundle.log_streams) > 0
    assert len(bundle.features) > 0
    assert len(bundle.labels) > 0
    assert len(bundle.eval_suites) > 0


def test_canonical_json_no_html_escape() -> None:
    obj = {"z": "a<b&c>d", "a": {"k2": 2, "k1": 1}}
    raw = canonical_json(obj).decode("utf-8")
    assert raw == '{"a":{"k1":1,"k2":2},"z":"a<b&c>d"}'
    full, s8 = hash_canonical(obj)
    assert len(full) == 64 and s8 == full[:8]

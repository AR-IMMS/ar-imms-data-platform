from __future__ import annotations

import json
import subprocess
from pathlib import Path

from arimms_dp.config import canonical_json, hash_canonical, load_bundle


REPO_ROOT = Path(__file__).resolve().parents[2]


def test_go_python_definition_hash_parity() -> None:
    defs_dir = REPO_ROOT / "definitions"
    schemas_dir = REPO_ROOT / "schemas" / "definitions"

    py_bundle = load_bundle(defs_dir, schemas_dir)

    proc = subprocess.run(
        [
            "go",
            "run",
            "./cmd/dp",
            "validate",
            "--definitions",
            str(defs_dir),
            "--schemas",
            str(schemas_dir),
            "--json",
        ],
        cwd=REPO_ROOT / "go",
        capture_output=True,
        text=True,
        check=True,
    )
    go_out = json.loads(proc.stdout)

    assert py_bundle.hashes == go_out["hashes"]
    assert py_bundle.bundle_hash == go_out["bundle_hash"]


def test_canonical_json_no_html_escape() -> None:
    obj = {"z": "a<b&c>d", "a": {"k2": 2, "k1": 1}}
    raw = canonical_json(obj).decode("utf-8")
    assert raw == '{"a":{"k1":1,"k2":2},"z":"a<b&c>d"}'
    full, s8 = hash_canonical(obj)
    assert len(full) == 64 and s8 == full[:8]

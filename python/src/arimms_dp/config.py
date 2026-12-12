from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import jsonschema
import yaml

KIND_TO_SCHEMA: dict[str, str] = {
    "SourceDefinition": "source.schema.json",
    "MetricDefinition": "metric.schema.json",
    "LogStreamDefinition": "log-stream.schema.json",
    "TraceQueryDefinition": "trace-query.schema.json",
    "TopologyRules": "topology.schema.json",
    "LeakageDenylist": "leakage-denylist.schema.json",
    "FeatureSet": "feature-set.schema.json",
    "LabelSet": "label-set.schema.json",
    "EvaluationSuite": "evaluation-suite.schema.json",
}

_DURATION_RE = re.compile(r"^(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)$")


def parse_duration_ms(text: str) -> int:
    """Parse a Go-style duration string like '15s', '5m', '60s', '500ms' into milliseconds."""
    s = str(text).strip()
    m = _DURATION_RE.match(s)
    if not m:
        raise ValueError(f"invalid duration {text!r}")
    val = float(m.group(1))
    unit = m.group(2)
    mult = {
        "ns": 1e-6,
        "us": 1e-3,
        "µs": 1e-3,
        "ms": 1.0,
        "s": 1000.0,
        "m": 60_000.0,
        "h": 3_600_000.0,
    }[unit]
    return int(round(val * mult))


def canonical_json(obj: Any) -> bytes:
    """Serialize obj identically to Go's config.CanonicalJSON (sorted keys, compact, unescaped UTF-8)."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def hash_canonical(obj: Any) -> tuple[str, str]:
    """Return (sha256_hex, short8) matching Go's config.HashCanonical."""
    digest = hashlib.sha256(canonical_json(obj)).hexdigest()
    return digest, digest[:8]


@dataclass
class Bundle:
    sources: dict[str, dict[str, Any]] = field(default_factory=dict)
    metrics: dict[str, dict[str, Any]] = field(default_factory=dict)
    log_streams: dict[str, dict[str, Any]] = field(default_factory=dict)
    traces: dict[str, dict[str, Any]] = field(default_factory=dict)
    topology: dict[str, dict[str, Any]] = field(default_factory=dict)
    denylists: dict[str, dict[str, Any]] = field(default_factory=dict)
    features: dict[str, dict[str, Any]] = field(default_factory=dict)
    labels: dict[str, dict[str, Any]] = field(default_factory=dict)
    eval_suites: dict[str, dict[str, Any]] = field(default_factory=dict)

    hashes: dict[str, str] = field(default_factory=dict)
    short8: dict[str, str] = field(default_factory=dict)
    bundle_hash: str = ""


def _load_validators(schemas_dir: Path) -> dict[str, jsonschema.Draft202012Validator]:
    validators: dict[str, jsonschema.Draft202012Validator] = {}
    for kind, filename in KIND_TO_SCHEMA.items():
        schema_path = schemas_dir / filename
        schema_doc = json.loads(schema_path.read_text(encoding="utf-8"))
        jsonschema.Draft202012Validator.check_schema(schema_doc)
        validators[kind] = jsonschema.Draft202012Validator(schema_doc)
    return validators


def load_bundle(definitions_dir: Path | str, schemas_dir: Path | str) -> Bundle:
    defs_path = Path(definitions_dir)
    schemas_path = Path(schemas_dir)
    validators = _load_validators(schemas_path)

    files = sorted(
        [p for p in defs_path.rglob("*") if p.is_file() and p.suffix.lower() in {".yaml", ".yml"}]
    )
    if not files:
        raise ValueError(f"no YAML definition files found in {defs_path}")

    bundle = Bundle()
    kind_target = {
        "SourceDefinition": bundle.sources,
        "MetricDefinition": bundle.metrics,
        "LogStreamDefinition": bundle.log_streams,
        "TraceQueryDefinition": bundle.traces,
        "TopologyRules": bundle.topology,
        "LeakageDenylist": bundle.denylists,
        "FeatureSet": bundle.features,
        "LabelSet": bundle.labels,
        "EvaluationSuite": bundle.eval_suites,
    }

    for f in files:
        text = f.read_text(encoding="utf-8")
        for idx, doc in enumerate(yaml.safe_load_all(text)):
            if not doc:
                continue
            if not isinstance(doc, dict) or "kind" not in doc:
                raise ValueError(f"{f} doc[{idx}]: missing required 'kind'")
            kind = doc["kind"]
            if kind not in validators:
                raise ValueError(f"{f} doc[{idx}]: unsupported kind {kind!r}")
            validators[kind].validate(doc)

            doc_id = doc["metadata"]["id"]
            bucket = kind_target[kind]
            if doc_id in bucket:
                raise ValueError(f"{f} doc[{idx}]: duplicate {kind} id {doc_id!r}")
            bucket[doc_id] = doc

            full_hex, s8 = hash_canonical(doc)
            key = f"{kind}/{doc_id}"
            bundle.hashes[key] = full_hex
            bundle.short8[key] = s8

    _validate_semantic(bundle)
    bundle_hash, _ = hash_canonical(bundle.hashes)
    bundle.bundle_hash = bundle_hash
    return bundle


def _validate_semantic(b: Bundle) -> None:
    for mid, m in b.metrics.items():
        if m["spec"]["source"] not in b.sources:
            raise ValueError(f"metric {mid!r} references unknown source {m['spec']['source']!r}")
    for lid, ls in b.log_streams.items():
        if ls["spec"]["source"] not in b.sources:
            raise ValueError(f"log stream {lid!r} references unknown source {ls['spec']['source']!r}")
        if ls["spec"]["templates"]["id_strategy"] != "sha256_12":
            raise ValueError(f"log stream {lid!r} must use id_strategy sha256_12")
    for fid, fs in b.features.items():
        if not fs["spec"].get("causal"):
            raise ValueError(f"feature set {fid!r} must enforce causal: true")
        parse_duration_ms(fs["spec"]["step"])

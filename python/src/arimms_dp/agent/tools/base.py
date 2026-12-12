from __future__ import annotations

import hashlib
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Literal

import yaml

from arimms_dp.agent.budget import ToolBudget
from arimms_dp.agent.config import AgentSettings
from arimms_dp.agent.contracts import ContextAsset, CoverageMetadata, InvestigationContext, ToolResponseEnvelope
from arimms_dp.agent.http_readonly import ReadOnlyHttpClient
from arimms_dp.config import canonical_json


def make_query_ref(tool_name: str, args: dict[str, Any]) -> str:
    digest = hashlib.sha256(canonical_json(args)).hexdigest()[:12]
    return f"{tool_name}:{digest}"


def escape_promql_value(val: str) -> str:
    return val.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


_METRICS_CACHE: dict[str, dict[str, dict[str, Any]]] = {}


def load_metric_definitions(definitions_dir: Path) -> dict[str, dict[str, Any]]:
    key = str(definitions_dir.resolve())
    if key in _METRICS_CACHE:
        return _METRICS_CACHE[key]
    out: dict[str, dict[str, Any]] = {}
    metrics_dir = definitions_dir / "metrics"
    if metrics_dir.is_dir():
        for path in sorted(metrics_dir.glob("*.yaml")):
            with open(path, "r", encoding="utf-8") as fh:
                for doc in yaml.safe_load_all(fh):
                    if isinstance(doc, dict) and doc.get("kind") == "MetricDefinition":
                        mid = str(doc.get("metadata", {}).get("id", "")).strip()
                        if mid:
                            out[mid] = doc
    _METRICS_CACHE[key] = out
    return out


@dataclass
class ToolContext:
    investigation_ctx: InvestigationContext
    settings: AgentSettings
    http_client: ReadOnlyHttpClient
    budget: ToolBudget
    now_epoch: Callable[[], float] = time.time
    metric_defs: dict[str, dict[str, Any]] = field(default_factory=dict)
    asset_map: dict[str, ContextAsset] = field(init=False)
    recorded_query_refs: set[str] = field(default_factory=set)

    def __post_init__(self) -> None:
        self.asset_map = {a.asset_ref: a for a in self.investigation_ctx.assets}
        if not self.metric_defs:
            self.metric_defs = load_metric_definitions(self.settings.definitions_dir)


ToolHandler = Callable[["ToolContext", dict[str, Any]], Awaitable[ToolResponseEnvelope]]


@dataclass(frozen=True)
class ToolSpec:
    name: str
    description: str
    parameters_schema: dict[str, Any]
    handler: ToolHandler
    read_only: Literal[True] = True


class ToolRegistry:
    def __init__(self) -> None:
        self._tools: dict[str, ToolSpec] = {}

    def register(self, spec: ToolSpec) -> None:
        if spec.read_only is not True:
            raise ValueError(f"Only read_only=True tools may register, got {spec.name}")
        self._tools[spec.name] = spec

    def specs(self) -> list[ToolSpec]:
        return [self._tools[k] for k in sorted(self._tools.keys())]

    def get(self, name: str) -> ToolSpec:
        if name not in self._tools:
            raise KeyError(f"Unknown read-only tool: {name}")
        return self._tools[name]

    async def invoke(self, ctx: ToolContext, name: str, args: dict[str, Any]) -> ToolResponseEnvelope:
        spec = self.get(name)
        ctx.budget.acquire_call(name)
        env = await spec.handler(ctx, args)
        ctx.recorded_query_refs.add(env.query_ref)
        return env


_SAFE_METRIC_ID = re.compile(r"^[a-zA-Z0-9_.:-]+$")


def missing_envelope(query_ref: str, reason: str, status: Literal["stale", "missing_data", "partial"] = "missing_data", staleness_s: float | None = None, last_sample_at: str | None = None) -> ToolResponseEnvelope:
    return ToolResponseEnvelope(
        data=None,
        coverage=CoverageMetadata(
            status=status,
            last_sample_at=last_sample_at,
            staleness_s=staleness_s,
            reason=reason,
        ),
        truncated=False,
        query_ref=query_ref,
    )

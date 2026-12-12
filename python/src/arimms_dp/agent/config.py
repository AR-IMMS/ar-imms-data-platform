from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _default_repo_root() -> Path:
    # Works both inside /app (container) and editable local dev (python/src/arimms_dp/agent/config.py)
    here = Path(__file__).resolve()
    for parent in here.parents:
        if (parent / "definitions").is_dir() and (parent / "schemas").is_dir():
            return parent
    return Path("/app")


@dataclass(frozen=True)
class AgentSettings:
    prometheus_url: str
    loki_url: str
    tempo_url: str
    core_callback_base_url: str
    monitoring_sre_agent_token: str
    sre_agent_dispatch_token: str
    llm_provider: str
    gemini_api_key: str
    gemini_model: str
    host: str
    port: int
    definitions_dir: Path
    schemas_dir: Path
    max_tool_calls: int = 12
    max_wall_clock_s: int = 60
    stale_threshold_s: int = 90
    max_concurrency: int = 2

    @classmethod
    def from_env(cls) -> AgentSettings:
        root = _default_repo_root()
        defs = Path(os.getenv("ARIMMS_DEFINITIONS_DIR", str(root / "definitions")))
        schemas = Path(os.getenv("ARIMMS_SCHEMAS_DIR", str(root / "schemas")))
        gemini_key = os.getenv("GEMINI_API_KEY", "").strip()
        raw_provider = os.getenv("SRE_AGENT_LLM_PROVIDER", "gemini").strip().lower()
        provider = raw_provider if raw_provider in ("gemini", "deterministic") else "deterministic"
        if provider == "gemini" and not gemini_key:
            provider = "deterministic"

        gemini_model = os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip() or "gemini-2.5-flash"
        if gemini_model != "gemini-2.5-flash":
            raise ValueError(f"Only gemini-2.5-flash is permitted for GEMINI_MODEL, got {gemini_model!r}")

        return cls(
            prometheus_url=os.getenv("PROMETHEUS_URL", "http://prometheus:9090").rstrip("/"),
            loki_url=os.getenv("LOKI_URL", "http://loki:3100").rstrip("/"),
            tempo_url=os.getenv("TEMPO_URL", "http://tempo:3200").rstrip("/"),
            core_callback_base_url=os.getenv("CORE_CALLBACK_BASE_URL", "http://core-backend:8080").rstrip("/"),
            monitoring_sre_agent_token=os.getenv("MONITORING_SRE_AGENT_TOKEN", "").strip(),
            sre_agent_dispatch_token=os.getenv("SRE_AGENT_DISPATCH_TOKEN", "").strip(),
            llm_provider=provider,
            gemini_api_key=gemini_key,
            gemini_model=gemini_model,
            host=os.getenv("SRE_AGENT_HOST", "0.0.0.0"),
            port=int(os.getenv("SRE_AGENT_PORT", "8090")),
            definitions_dir=defs,
            schemas_dir=schemas,
        )

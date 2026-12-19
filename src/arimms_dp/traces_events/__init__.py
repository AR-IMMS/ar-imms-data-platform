"""Block 4: Optional Traces (RED) & Change/Deploy Events ingestion."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ChangeEvent:
    asset_ref: str
    event_type: str
    occurred_at: str
    detail: str = ""

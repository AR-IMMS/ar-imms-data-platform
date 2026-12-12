from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any


class BaseRCARanker(ABC):
    name: str = ""

    @abstractmethod
    def rank(
        self,
        entity_scores_by_ts: dict[str, list[tuple[int, float]]],
        topology_edges: list[dict[str, Any]],
        onset_ts_ms: int,
        window_ms: int = 60_000,
    ) -> list[tuple[str, float]]:
        """Rank entities in descending order of root-cause likelihood."""

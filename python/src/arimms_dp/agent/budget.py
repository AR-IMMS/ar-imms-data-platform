from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Callable


class BudgetExhausted(RuntimeError):
    """Raised when the investigation exceeds max tool calls or wall-clock deadline."""


@dataclass
class ToolBudget:
    max_calls: int = 12
    max_wall_clock_s: float = 60.0
    clock: Callable[[], float] = time.monotonic
    tool_calls: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    started_at: float = field(default=0.0, init=False)

    def __post_init__(self) -> None:
        self.started_at = self.clock()

    @property
    def deadline(self) -> float:
        return self.started_at + float(self.max_wall_clock_s)

    def remaining_seconds(self) -> float:
        return max(0.0, self.deadline - self.clock())

    def remaining_calls(self) -> int:
        return max(0, self.max_calls - self.tool_calls)

    def check_deadline(self) -> None:
        if self.clock() >= self.deadline:
            raise BudgetExhausted(
                f"Investigation wall-clock budget ({self.max_wall_clock_s}s) exhausted"
            )

    def acquire_call(self, tool_name: str) -> None:
        self.check_deadline()
        if self.tool_calls >= self.max_calls:
            raise BudgetExhausted(
                f"Investigation tool-call budget ({self.max_calls}) exhausted before {tool_name}"
            )
        self.tool_calls += 1

    def add_usage(self, prompt_tokens: int = 0, completion_tokens: int = 0) -> None:
        self.prompt_tokens += max(0, int(prompt_tokens))
        self.completion_tokens += max(0, int(completion_tokens))

    def wall_clock_ms(self) -> int:
        elapsed = max(0.0, (self.clock() - self.started_at) * 1000.0)
        return min(int(round(elapsed)), int(self.max_wall_clock_s * 1000))

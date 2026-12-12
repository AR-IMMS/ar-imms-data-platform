from __future__ import annotations

import pytest

from arimms_dp.agent.budget import BudgetExhausted, ToolBudget


def test_budget_enforces_max_tool_calls():
    now = [100.0]
    budget = ToolBudget(max_calls=12, max_wall_clock_s=60.0, clock=lambda: now[0])
    for i in range(12):
        budget.acquire_call(f"tool_{i}")
        now[0] += 0.25
    assert budget.tool_calls == 12
    assert budget.remaining_calls() == 0

    with pytest.raises(BudgetExhausted):
        budget.acquire_call("tool_13")

    assert budget.wall_clock_ms() <= 60_000


def test_budget_enforces_wall_clock_deadline():
    now = [500.0]
    budget = ToolBudget(max_calls=12, max_wall_clock_s=60.0, clock=lambda: now[0])
    budget.acquire_call("prefetch")
    now[0] = 560.1
    with pytest.raises(BudgetExhausted):
        budget.acquire_call("stage2_query")
    assert budget.wall_clock_ms() == 60_000

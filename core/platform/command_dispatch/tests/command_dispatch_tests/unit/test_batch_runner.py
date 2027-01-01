"""Unit tests for Root-1 command_dispatch.batch_runner bounded execution & aggregation."""

from __future__ import annotations

import pytest

from command_dispatch import CommandBatchSummary, CommandItemOutcome, run_bounded_command_batch
from seedwork import DomainError, Result, TransientError


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_bounded_command_batch_aggregates_outcome_counts() -> None:
    outcomes_by_item = {
        "c1": CommandItemOutcome(is_terminal=True, is_retry_scheduled=False),
        "c2": CommandItemOutcome(is_terminal=False, is_retry_scheduled=True),
        "c3": CommandItemOutcome(
            is_terminal=False, is_retry_scheduled=False, is_awaiting_response=True
        ),
    }

    async def _run(item_id: str) -> Result[CommandItemOutcome, DomainError]:
        return Result.ok(outcomes_by_item[item_id])

    res = await run_bounded_command_batch(("c1", "c2", "c3"), _run, max_concurrency=2)
    assert res.is_ok
    assert res.unwrap() == CommandBatchSummary(
        processed_count=3,
        terminal_count=1,
        retry_scheduled_count=1,
        awaiting_response_count=1,
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_bounded_command_batch_returns_first_error() -> None:
    async def _run(item_id: str) -> Result[CommandItemOutcome, DomainError]:
        if item_id == "bad":
            return Result.fail(TransientError(code="UPSTREAM_DOWN", message="Upstream down"))
        return Result.ok(CommandItemOutcome(is_terminal=True, is_retry_scheduled=False))

    res = await run_bounded_command_batch(("ok", "bad"), _run)
    assert res.is_err
    assert res.unwrap_err().code == "UPSTREAM_DOWN"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_bounded_command_batch_handles_empty_input() -> None:
    async def _run(_item_id: str) -> Result[CommandItemOutcome, DomainError]:
        return Result.ok(CommandItemOutcome(is_terminal=True, is_retry_scheduled=False))

    res = await run_bounded_command_batch((), _run)
    assert res.is_ok
    assert res.unwrap() == CommandBatchSummary(0, 0, 0, 0)

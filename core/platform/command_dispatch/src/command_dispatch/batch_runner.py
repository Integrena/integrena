"""Generic bounded async command-chunk fan-out and summary aggregation (Temporal-free)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass

from seedwork import DomainError, Result, run_bounded_async

DEFAULT_MAX_COMMAND_CONCURRENCY = 20


@dataclass(frozen=True, slots=True)
class CommandItemOutcome:
    """Normalized execution outcome for one command item in a bulk command batch."""

    is_terminal: bool
    is_retry_scheduled: bool
    is_awaiting_response: bool = False


@dataclass(frozen=True, slots=True)
class CommandBatchSummary:
    """Aggregated outcome counters returned after executing a bounded command chunk."""

    processed_count: int
    terminal_count: int
    retry_scheduled_count: int
    awaiting_response_count: int = 0


async def run_bounded_command_batch[ItemT](
    items: Sequence[ItemT],
    execute_one: Callable[[ItemT], Awaitable[Result[CommandItemOutcome, DomainError]]],
    *,
    max_concurrency: int = DEFAULT_MAX_COMMAND_CONCURRENCY,
) -> Result[CommandBatchSummary, DomainError]:
    """Run ``execute_one`` across ``items`` with bounded concurrency and aggregate counts."""
    if not items:
        return Result.ok(CommandBatchSummary(0, 0, 0, 0))
    results = await run_bounded_async(items, execute_one, max_concurrency=max_concurrency)
    for res in results:
        if res.is_err:
            return Result.fail(res.unwrap_err())
    outcomes = [res.unwrap() for res in results]
    return Result.ok(
        CommandBatchSummary(
            processed_count=len(outcomes),
            terminal_count=sum(1 for o in outcomes if o.is_terminal),
            retry_scheduled_count=sum(1 for o in outcomes if o.is_retry_scheduled),
            awaiting_response_count=sum(1 for o in outcomes if o.is_awaiting_response),
        )
    )


__all__ = [
    "DEFAULT_MAX_COMMAND_CONCURRENCY",
    "CommandBatchSummary",
    "CommandItemOutcome",
    "run_bounded_command_batch",
]

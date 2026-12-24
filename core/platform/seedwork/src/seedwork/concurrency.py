"""Pure industry-agnostic sequence chunking and bounded async fan-out helpers."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterator, Sequence


def chunk_sequence[T](items: Sequence[T], *, size: int) -> Iterator[Sequence[T]]:
    """Yield contiguous slices of ``items`` of at most ``size`` elements."""
    if isinstance(size, bool) or size <= 0:
        raise ValueError("chunk_sequence size must be an integer > 0.")
    for start in range(0, len(items), size):
        yield items[start : start + size]


async def run_bounded_async[TItem, TResult](
    items: Sequence[TItem],
    worker: Callable[[TItem], Awaitable[TResult]],
    *,
    max_concurrency: int,
) -> list[TResult]:
    """Execute ``worker`` over ``items`` with an ``asyncio.Semaphore`` bound, preserving order."""
    if isinstance(max_concurrency, bool) or max_concurrency <= 0:
        raise ValueError("run_bounded_async max_concurrency must be an integer > 0.")
    if not items:
        return []
    semaphore = asyncio.Semaphore(max_concurrency)

    async def _run_one(item: TItem) -> TResult:
        async with semaphore:
            return await worker(item)

    return list(await asyncio.gather(*(_run_one(item) for item in items)))


__all__ = [
    "chunk_sequence",
    "run_bounded_async",
]

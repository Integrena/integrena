"""Pure SRP unit tests for seedwork.concurrency helpers."""

from __future__ import annotations

import asyncio

import pytest

from seedwork import chunk_sequence, run_bounded_async


@pytest.mark.unit
def test_chunk_sequence_splits_evenly_with_remainder() -> None:
    chunks = list(chunk_sequence([1, 2, 3, 4, 5], size=2))
    assert chunks == [[1, 2], [3, 4], [5]]


@pytest.mark.unit
def test_chunk_sequence_rejects_non_positive_size() -> None:
    with pytest.raises(ValueError, match="> 0"):
        list(chunk_sequence([1, 2], size=0))


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_bounded_async_preserves_order_respects_concurrency_limit() -> None:
    active = 0
    peak = 0

    async def _worker(value: int) -> int:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.01)
        active -= 1
        return value * 10

    results = await run_bounded_async([1, 2, 3, 4, 5], _worker, max_concurrency=2)
    assert results == [10, 20, 30, 40, 50]
    assert peak <= 2


@pytest.mark.unit
@pytest.mark.asyncio
async def test_run_bounded_async_returns_empty_for_empty_input() -> None:
    async def _worker(value: int) -> int:
        return value

    assert await run_bounded_async([], _worker, max_concurrency=4) == []

"""Generic paginated read-model result container (zero transport dependencies)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class OpsPage[TItem]:
    """Paginated read-only result returned by operational store list queries."""

    items: tuple[TItem, ...]
    total_count: int


__all__ = ["OpsPage"]

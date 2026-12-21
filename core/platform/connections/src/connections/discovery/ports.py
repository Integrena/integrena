"""Hexagonal port and DTOs for external REST entity discovery and batch extraction."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

from connections.manifests import DiscoveredEntitySchema
from seedwork import DomainError, JsonDict, Result


@dataclass(frozen=True)
class EntityBatchPage:
    """Paginated batch of raw entity records returned by an external endpoint."""

    entity_name: str
    records: tuple[JsonDict, ...]
    next_cursor: str | None = None
    has_more: bool = False


class EntityDiscoveryPort(Protocol):
    """Hexagonal port for testing external connections, discovering schemas, and fetching pages."""

    async def test_connection(
        self,
        endpoint_url: str,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> Result[str, DomainError]: ...

    async def discover_entities(
        self,
        endpoint_url: str,
        *,
        vendor: str,
        headers: Mapping[str, str] | None = None,
    ) -> Result[tuple[DiscoveredEntitySchema, ...], DomainError]: ...

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]: ...

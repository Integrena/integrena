"""Hexagonal ports and DTOs for entity discovery, topic inspection, and path inspection."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from connections.capabilities import DiscoverySource, DiscoveryStrategy
from connections.domain import ConnectionSpec
from connections.manifests import DiscoveredEntitySchema
from seedwork import DomainError, JsonDict, Result


@dataclass(frozen=True)
class EntityBatchPage:
    """Paginated batch of raw entity records returned by an external endpoint."""

    entity_name: str
    records: tuple[JsonDict, ...]
    next_cursor: str | None = None
    has_more: bool = False


@dataclass(frozen=True)
class DiscoveredEntitiesResult:
    """Typed entity discovery outcome preserving live vs curated-catalog provenance."""

    source: DiscoverySource
    entities: tuple[DiscoveredEntitySchema, ...]


@dataclass(frozen=True)
class InspectedTopicDto:
    """Metadata for one broker topic discovered via TopicInspectionPort."""

    topic: str
    partition_count: int


@dataclass(frozen=True)
class InspectedMessageSampleDto:
    """Bounded, PII-scrubbed read-only message preview sampled from a broker topic."""

    topic: str
    partition: int
    offset: int
    timestamp_utc: datetime | None
    key: str | None
    payload_preview: str
    truncated: bool = False


@dataclass(frozen=True)
class TopicInspectionResult:
    """Combined broker topic listing and optional bounded message samples."""

    topics: tuple[InspectedTopicDto, ...]
    samples: tuple[InspectedMessageSampleDto, ...] = ()


@dataclass(frozen=True)
class InspectedPathEntryDto:
    """Metadata for one remote file or directory entry matched during path inspection."""

    path: str
    name: str
    size_bytes: int
    modified_at_utc: datetime | None
    is_directory: bool
    matches_glob: bool


@dataclass(frozen=True)
class PathInspectionResult:
    """Bounded remote directory/prefix listing evaluated against an operator glob pattern."""

    directory: str
    glob_pattern: str
    entries: tuple[InspectedPathEntryDto, ...]
    matched_count: int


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
        strategy: DiscoveryStrategy | None = None,
    ) -> Result[DiscoveredEntitiesResult, DomainError]: ...

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]: ...


class TopicInspectionPort(Protocol):
    """Hexagonal port for single-pass read-only broker topic discovery and bounded peeking."""

    async def inspect_topics(
        self,
        connection: ConnectionSpec,
        *,
        peek_topic: str | None = None,
        peek_limit: int = 0,
    ) -> Result[TopicInspectionResult, DomainError]: ...


class PathInspectionPort(Protocol):
    """Hexagonal port for bounded, traversal-safe directory/prefix listing and glob preview."""

    async def list_paths(
        self,
        connection: ConnectionSpec,
        *,
        directory: str,
        glob_pattern: str = "*",
        limit: int = 50,
    ) -> Result[PathInspectionResult, DomainError]: ...


__all__ = [
    "DiscoveredEntitiesResult",
    "EntityBatchPage",
    "EntityDiscoveryPort",
    "InspectedMessageSampleDto",
    "InspectedPathEntryDto",
    "InspectedTopicDto",
    "PathInspectionPort",
    "PathInspectionResult",
    "TopicInspectionPort",
    "TopicInspectionResult",
]

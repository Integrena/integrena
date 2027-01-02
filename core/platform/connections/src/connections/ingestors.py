"""Domain-agnostic Strategy port and Open-Closed registry for canonical entity record ingestors."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from seedwork import DomainError, JsonDict, Result


@dataclass(frozen=True, slots=True)
class IngestedRecordRef:
    """Canonical record identity and non-PII summary returned by an entity record ingestor."""

    entity_key: str
    record_id: str
    display_key: str
    secondary_key: str | None = None
    summary: str | None = None
    status: str | None = None


class EntityRecordIngestorPort(Protocol):
    """Strategy port normalizing and persisting one canonical entity type into its table."""

    @property
    def entity_type(self) -> str: ...

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[IngestedRecordRef, DomainError]: ...


class EntityRecordIngestorRegistry:
    """Open/Closed registry routing records across solutions and apps by canonical entity type."""

    def __init__(self, ingestors: Sequence[EntityRecordIngestorPort] = ()) -> None:
        self._handlers: dict[str, EntityRecordIngestorPort] = {}
        for ingestor in ingestors:
            self.register(ingestor)

    def register(
        self,
        ingestor: EntityRecordIngestorPort,
        *,
        fail_on_duplicate: bool = False,
    ) -> None:
        key = str(ingestor.entity_type).strip().upper()
        if not key:
            raise ValueError("EntityRecordIngestorPort.entity_type must be non-empty.")
        if fail_on_duplicate and key in self._handlers:
            raise ValueError(f"Duplicate EntityRecordIngestorPort registered for '{key}'.")
        self._handlers[key] = ingestor

    def merge(
        self,
        other: EntityRecordIngestorRegistry,
        *,
        fail_on_duplicate: bool = True,
    ) -> None:
        """Merge all ingestors from another module's registry (fail-closed on collisions)."""
        for ingestor in other._handlers.values():
            self.register(ingestor, fail_on_duplicate=fail_on_duplicate)

    def resolve(self, entity_type: str) -> EntityRecordIngestorPort | None:
        return self._handlers.get(str(entity_type).strip().upper())

    def registered_entity_types(self) -> tuple[str, ...]:
        return tuple(sorted(self._handlers))


__all__ = [
    "EntityRecordIngestorPort",
    "EntityRecordIngestorRegistry",
    "IngestedRecordRef",
]

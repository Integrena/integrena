"""Strategy port, result reference, and Open-Closed registry for entity record ingestors."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from energy.domain.models import EnergyEntity
from seedwork import DomainError, JsonDict, Result


@dataclass(frozen=True, slots=True)
class IngestedRecordRef:
    """Canonical record identity & non-PII summary returned by an entity record ingestor."""

    entity_key: str
    record_id: str
    display_key: str
    secondary_key: str | None = None
    summary: str | None = None
    status: str | None = None


class EntityRecordIngestorPort(Protocol):
    """Strategy port normalizing and persisting one entity type into its canonical table."""

    @property
    def entity_type(self) -> EnergyEntity: ...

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
    """Open/Closed Strategy registry routing records to entity-specific normalized table handlers."""

    def __init__(self, ingestors: tuple[EntityRecordIngestorPort, ...] = ()) -> None:
        self._handlers: dict[str, EntityRecordIngestorPort] = {}
        for ingestor in ingestors:
            self.register(ingestor)

    def register(self, ingestor: EntityRecordIngestorPort) -> None:
        self._handlers[str(ingestor.entity_type).strip().upper()] = ingestor

    def resolve(self, entity_type: str) -> EntityRecordIngestorPort | None:
        return self._handlers.get(str(entity_type).strip().upper())


__all__ = [
    "EntityRecordIngestorPort",
    "EntityRecordIngestorRegistry",
    "IngestedRecordRef",
]

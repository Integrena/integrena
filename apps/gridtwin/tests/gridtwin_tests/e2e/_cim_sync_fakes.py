"""Typed in-memory repository fakes for Premise, ServicePoint, and GridTopology GridTwin E2E."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import datetime

from energy.domain.models import (
    EntityRecordLifecycleState,
    GridTopology,
    Premise,
    ServicePoint,
)
from seedwork import DomainError, Result


class InMemoryGridTwinPremiseRepo:
    def __init__(self) -> None:
        self._by_id: dict[str, Premise] = {}

    async def get_by_id(self, premise_id: str) -> Premise | None:
        return self._by_id.get(premise_id)

    async def get_by_code(self, premise_code: str) -> Premise | None:
        matches = sorted(
            (
                p
                for p in self._by_id.values()
                if p.premise_code == premise_code
                and p.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
            ),
            key=lambda p: (not p.is_primary, p.id),
        )
        return matches[0] if matches else None

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> Premise | None:
        return next(
            (
                p
                for p in self._by_id.values()
                if p.source_connection_id == connection_id
                and p.external_entity_id == external_entity_id
            ),
            None,
        )

    async def list_by_group(self, group_id: str) -> Sequence[Premise]:
        return [p for p in self._by_id.values() if p.group_id == group_id]

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[Premise]:
        rows = sorted(
            (
                p
                for p in self._by_id.values()
                if p.is_primary
                and p.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
                and (not after_id or p.id > after_id)
            ),
            key=lambda p: p.id,
        )
        return rows[:limit]

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]:
        self._by_id[premise.id] = premise
        return Result.ok(premise)

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        matched = [p for p in self._by_id.values() if p.group_id == group_id]
        for item in matched:
            self._by_id[item.id] = replace(
                item,
                record_lifecycle_state=EntityRecordLifecycleState.DELETED,
                updated_at_utc=updated_at_utc,
            )
        return Result.ok(len(matched))

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        matched = [p for p in self._by_id.values() if p.group_id == from_group_id]
        for item in matched:
            self._by_id[item.id] = replace(
                item, group_id=to_group_id, is_primary=False, updated_at_utc=updated_at_utc
            )
        return Result.ok(len(matched))


class InMemoryGridTwinServicePointRepo:
    def __init__(self) -> None:
        self._by_id: dict[str, ServicePoint] = {}

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
        return self._by_id.get(service_point_id)

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
        matches = sorted(
            (
                s
                for s in self._by_id.values()
                if s.service_point_code == service_point_code
                and s.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
            ),
            key=lambda s: (not s.is_primary, s.id),
        )
        return matches[0] if matches else None

    async def get_by_codes(self, service_point_codes: Sequence[str]) -> Mapping[str, ServicePoint]:
        return {
            c: found
            for c in service_point_codes
            if (found := await self.get_by_code(c)) is not None
        }

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> ServicePoint | None:
        return next(
            (
                s
                for s in self._by_id.values()
                if s.source_connection_id == connection_id
                and s.external_entity_id == external_entity_id
            ),
            None,
        )

    async def list_by_group(self, group_id: str) -> Sequence[ServicePoint]:
        return [s for s in self._by_id.values() if s.group_id == group_id]

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[ServicePoint]:
        rows = sorted(
            (
                s
                for s in self._by_id.values()
                if s.is_primary
                and s.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
                and (not after_id or s.id > after_id)
            ),
            key=lambda s: s.id,
        )
        return rows[:limit]

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]:
        self._by_id[service_point.id] = service_point
        return Result.ok(service_point)

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        matched = [s for s in self._by_id.values() if s.group_id == group_id]
        for item in matched:
            self._by_id[item.id] = replace(
                item,
                record_lifecycle_state=EntityRecordLifecycleState.DELETED,
                updated_at_utc=updated_at_utc,
            )
        return Result.ok(len(matched))

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        matched = [s for s in self._by_id.values() if s.group_id == from_group_id]
        for item in matched:
            self._by_id[item.id] = replace(
                item, group_id=to_group_id, is_primary=False, updated_at_utc=updated_at_utc
            )
        return Result.ok(len(matched))


class InMemoryGridTwinGridTopologyRepo:
    def __init__(self) -> None:
        self._by_id: dict[str, GridTopology] = {}

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None:
        matches = sorted(
            (
                t
                for t in self._by_id.values()
                if t.service_point_code == service_point_code
                and t.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
            ),
            key=lambda t: (not t.is_primary, t.id),
        )
        return matches[0] if matches else None

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> GridTopology | None:
        return next(
            (
                t
                for t in self._by_id.values()
                if t.source_connection_id == connection_id
                and t.external_entity_id == external_entity_id
            ),
            None,
        )

    async def list_by_group(self, group_id: str) -> Sequence[GridTopology]:
        return [t for t in self._by_id.values() if t.group_id == group_id]

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[GridTopology]:
        rows = sorted(
            (
                t
                for t in self._by_id.values()
                if t.is_primary
                and t.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
                and (not after_id or t.id > after_id)
            ),
            key=lambda t: t.id,
        )
        return rows[:limit]

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]:
        self._by_id[topology.id] = topology
        return Result.ok(topology)

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        matched = [t for t in self._by_id.values() if t.group_id == group_id]
        for item in matched:
            self._by_id[item.id] = replace(
                item,
                record_lifecycle_state=EntityRecordLifecycleState.DELETED,
                updated_at_utc=updated_at_utc,
            )
        return Result.ok(len(matched))

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        matched = [t for t in self._by_id.values() if t.group_id == from_group_id]
        for item in matched:
            self._by_id[item.id] = replace(
                item, group_id=to_group_id, is_primary=False, updated_at_utc=updated_at_utc
            )
        return Result.ok(len(matched))

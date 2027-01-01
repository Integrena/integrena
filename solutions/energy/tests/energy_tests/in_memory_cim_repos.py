"""Shared in-memory Premise, ServicePoint, and GridTopology repository fakes for Energy tests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime

from energy.domain.models import (
    EntityRecordLifecycleState,
    GridTopology,
    GridTopologyRepositoryPort,
    Premise,
    PremiseRepositoryPort,
    ServicePoint,
    ServicePointLifecycleStatus,
    ServicePointRepositoryPort,
)
from seedwork import DomainError, Result, require_aware_utc


class InMemoryPremiseRepo(PremiseRepositoryPort):
    """Per-app canonical Premise in-memory store honoring group and connection identity."""

    def __init__(self, premises: Sequence[Premise] = ()) -> None:
        self._by_id: dict[str, Premise] = {}
        self._by_conn_ext: dict[tuple[str, str], str] = {}
        for item in premises:
            self._store(item)

    def _store(self, premise: Premise) -> Premise:
        if premise.source_connection_id and premise.external_entity_id:
            key = (premise.source_connection_id, premise.external_entity_id)
            existing_id = self._by_conn_ext.get(key)
            if existing_id is not None and existing_id != premise.id:
                premise = replace(premise, id=existing_id)
            self._by_conn_ext[key] = premise.id
        self._by_id[premise.id] = premise
        return premise

    async def get_by_id(self, premise_id: str) -> Premise | None:
        return self._by_id.get(premise_id.strip())

    async def get_by_code(self, premise_code: str) -> Premise | None:
        clean = premise_code.strip()
        matches = [
            p
            for p in self._by_id.values()
            if p.premise_code == clean
            and p.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
        ]
        if not matches:
            return None
        matches.sort(
            key=lambda p: (p.is_primary, p.updated_at_utc or datetime.min.replace(tzinfo=UTC)),
            reverse=True,
        )
        return matches[0]

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> Premise | None:
        pid = self._by_conn_ext.get((connection_id.strip(), external_entity_id.strip()))
        return None if pid is None else self._by_id.get(pid)

    async def list_by_group(self, group_id: str) -> Sequence[Premise]:
        clean = group_id.strip()
        rows = [p for p in self._by_id.values() if p.group_id == clean]
        rows.sort(key=lambda p: (not p.is_primary, p.source_connection_id or ""))
        return rows

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[Premise]:
        rows = sorted(
            (
                p
                for p in self._by_id.values()
                if p.is_primary
                and p.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
                and (after_id is None or p.id > after_id.strip())
            ),
            key=lambda p: p.id,
        )
        return rows[: max(1, min(limit, 1000))]

    async def upsert(self, premise: Premise) -> Result[Premise, DomainError]:
        return Result.ok(self._store(premise))

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        clean, utc_ts = group_id.strip(), updated_at_utc.astimezone(UTC)
        matched = [p for p in self._by_id.values() if p.group_id == clean]
        for item in matched:
            self._by_id[item.id] = replace(
                item,
                record_lifecycle_state=EntityRecordLifecycleState.DELETED,
                updated_at_utc=utc_ts,
            )
        return Result.ok(len(matched))

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        src, dst, utc_ts = (
            from_group_id.strip(),
            to_group_id.strip(),
            updated_at_utc.astimezone(UTC),
        )
        matched = [p for p in self._by_id.values() if p.group_id == src]
        for item in matched:
            self._by_id[item.id] = replace(
                item, group_id=dst, is_primary=False, updated_at_utc=utc_ts
            )
        return Result.ok(len(matched))


class InMemoryServicePointRepo(ServicePointRepositoryPort):
    """Per-app canonical ServicePoint in-memory store honoring group and connection identity."""

    def __init__(self, service_points: Sequence[ServicePoint] = ()) -> None:
        self._by_id: dict[str, ServicePoint] = {}
        self._by_conn_ext: dict[tuple[str, str], str] = {}
        for item in service_points:
            self._store(item)

    def _store(self, sp: ServicePoint) -> ServicePoint:
        if sp.source_connection_id and sp.external_entity_id:
            key = (sp.source_connection_id, sp.external_entity_id)
            existing_id = self._by_conn_ext.get(key)
            if existing_id is not None and existing_id != sp.id:
                sp = replace(sp, id=existing_id)
            self._by_conn_ext[key] = sp.id
        self._by_id[sp.id] = sp
        return sp

    async def get_by_id(self, service_point_id: str) -> ServicePoint | None:
        return self._by_id.get(service_point_id.strip())

    async def get_by_code(self, service_point_code: str) -> ServicePoint | None:
        clean = service_point_code.strip()
        matches = [
            s
            for s in self._by_id.values()
            if s.service_point_code == clean
            and s.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
        ]
        if not matches:
            return None
        matches.sort(
            key=lambda s: (s.is_primary, s.updated_at_utc or datetime.min.replace(tzinfo=UTC)),
            reverse=True,
        )
        return matches[0]

    async def get_by_codes(self, service_point_codes: Sequence[str]) -> Mapping[str, ServicePoint]:
        found: dict[str, ServicePoint] = {}
        for code in service_point_codes:
            clean = code.strip()
            if clean and clean not in found:
                row = await self.get_by_code(clean)
                if row is not None:
                    found[clean] = row
        return found

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> ServicePoint | None:
        sid = self._by_conn_ext.get((connection_id.strip(), external_entity_id.strip()))
        return None if sid is None else self._by_id.get(sid)

    async def list_by_group(self, group_id: str) -> Sequence[ServicePoint]:
        clean = group_id.strip()
        rows = [s for s in self._by_id.values() if s.group_id == clean]
        rows.sort(key=lambda s: (not s.is_primary, s.source_connection_id or ""))
        return rows

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[ServicePoint]:
        rows = sorted(
            (
                s
                for s in self._by_id.values()
                if s.is_primary
                and s.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
                and (after_id is None or s.id > after_id.strip())
            ),
            key=lambda s: s.id,
        )
        return rows[: max(1, min(limit, 1000))]

    async def upsert(self, service_point: ServicePoint) -> Result[ServicePoint, DomainError]:
        return Result.ok(self._store(service_point))

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        clean, utc_ts = group_id.strip(), updated_at_utc.astimezone(UTC)
        matched = [s for s in self._by_id.values() if s.group_id == clean]
        for item in matched:
            self._by_id[item.id] = replace(
                item,
                record_lifecycle_state=EntityRecordLifecycleState.DELETED,
                lifecycle_status=ServicePointLifecycleStatus.RETIRED,
                updated_at_utc=utc_ts,
            )
        return Result.ok(len(matched))

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        src, dst, utc_ts = (
            from_group_id.strip(),
            to_group_id.strip(),
            updated_at_utc.astimezone(UTC),
        )
        matched = [s for s in self._by_id.values() if s.group_id == src]
        for item in matched:
            self._by_id[item.id] = replace(
                item, group_id=dst, is_primary=False, updated_at_utc=utc_ts
            )
        return Result.ok(len(matched))


class InMemoryGridTopologyRepo(GridTopologyRepositoryPort):
    """Per-app canonical GridTopology in-memory store honoring group and connection identity."""

    def __init__(self, topologies: Sequence[GridTopology] = ()) -> None:
        self._by_id: dict[str, GridTopology] = {}
        self._by_conn_ext: dict[tuple[str, str], str] = {}
        for item in topologies:
            self._store(item)

    def _store(self, topo: GridTopology) -> GridTopology:
        if topo.source_connection_id and topo.external_entity_id:
            key = (topo.source_connection_id, topo.external_entity_id)
            existing_id = self._by_conn_ext.get(key)
            if existing_id is not None and existing_id != topo.id:
                topo = replace(topo, id=existing_id)
            self._by_conn_ext[key] = topo.id
        self._by_id[topo.id] = topo
        return topo

    async def get_by_service_point_code(self, service_point_code: str) -> GridTopology | None:
        clean = service_point_code.strip()
        matches = [
            t
            for t in self._by_id.values()
            if t.service_point_code == clean
            and t.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
        ]
        if not matches:
            return None
        matches.sort(
            key=lambda t: (t.is_primary, t.updated_at_utc or datetime.min.replace(tzinfo=UTC)),
            reverse=True,
        )
        return matches[0]

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> GridTopology | None:
        tid = self._by_conn_ext.get((connection_id.strip(), external_entity_id.strip()))
        return None if tid is None else self._by_id.get(tid)

    async def list_by_group(self, group_id: str) -> Sequence[GridTopology]:
        clean = group_id.strip()
        rows = [t for t in self._by_id.values() if t.group_id == clean]
        rows.sort(key=lambda t: (not t.is_primary, t.source_connection_id or ""))
        return rows

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[GridTopology]:
        rows = sorted(
            (
                t
                for t in self._by_id.values()
                if t.is_primary
                and t.record_lifecycle_state is EntityRecordLifecycleState.ACTIVE
                and (after_id is None or t.id > after_id.strip())
            ),
            key=lambda t: t.id,
        )
        return rows[: max(1, min(limit, 1000))]

    async def upsert(self, topology: GridTopology) -> Result[GridTopology, DomainError]:
        return Result.ok(self._store(topology))

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        clean, utc_ts = group_id.strip(), updated_at_utc.astimezone(UTC)
        matched = [t for t in self._by_id.values() if t.group_id == clean]
        for item in matched:
            self._by_id[item.id] = replace(
                item,
                record_lifecycle_state=EntityRecordLifecycleState.DELETED,
                updated_at_utc=utc_ts,
            )
        return Result.ok(len(matched))

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        src, dst, utc_ts = (
            from_group_id.strip(),
            to_group_id.strip(),
            updated_at_utc.astimezone(UTC),
        )
        matched = [t for t in self._by_id.values() if t.group_id == src]
        for item in matched:
            self._by_id[item.id] = replace(
                item, group_id=dst, is_primary=False, updated_at_utc=utc_ts
            )
        return Result.ok(len(matched))

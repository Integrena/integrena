"""Shared in-memory ConsumerRepositoryPort implementation for unit & workflow tests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime

from energy.domain.models import (
    Consumer,
    ConsumerLifecycleStatus,
    ConsumerRepositoryPort,
    EntityRecordLifecycleState,
)
from seedwork import DomainError, Result, require_aware_utc


class InMemoryConsumerRepo(ConsumerRepositoryPort):
    """Per-app canonical Consumer in-memory store honoring group and connection identity."""

    def __init__(self, consumers: Sequence[Consumer] = ()) -> None:
        self._by_id: dict[str, Consumer] = {}
        self._by_conn_ext: dict[tuple[str, str], str] = {}
        for item in consumers:
            self._store(item)

    def _store(self, consumer: Consumer) -> Consumer:
        if consumer.source_connection_id and consumer.external_entity_id:
            key = (consumer.source_connection_id, consumer.external_entity_id)
            existing_id = self._by_conn_ext.get(key)
            if existing_id is not None and existing_id != consumer.id:
                consumer = replace(consumer, id=existing_id)
            self._by_conn_ext[key] = consumer.id
        else:
            for existing in self._by_id.values():
                if (
                    existing.account_number == consumer.account_number
                    and existing.is_primary
                    and existing.source_connection_id is None
                ):
                    consumer = replace(consumer, id=existing.id)
                    break
        self._by_id[consumer.id] = consumer
        return consumer

    @property
    def all_records(self) -> tuple[Consumer, ...]:
        """Return all stored per-app Consumer rows (including tombstoned rows)."""
        return tuple(self._by_id.values())

    async def get_by_id(self, consumer_id: str) -> Consumer | None:
        return self._by_id.get(consumer_id.strip())

    async def get_by_account_number(self, account_number: str) -> Consumer | None:
        clean = account_number.strip()
        matches = [
            c
            for c in self._by_id.values()
            if c.account_number == clean
            and c.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE
        ]
        if not matches:
            return None
        matches.sort(
            key=lambda c: (
                c.is_primary,
                c.updated_at_utc or datetime.min.replace(tzinfo=UTC),
            ),
            reverse=True,
        )
        return matches[0]

    async def get_by_account_numbers(
        self, account_numbers: Sequence[str]
    ) -> Mapping[str, Consumer]:
        found: dict[str, Consumer] = {}
        for account in account_numbers:
            clean = account.strip()
            if not clean or clean in found:
                continue
            row = await self.get_by_account_number(clean)
            if row is not None:
                found[clean] = row
        return found

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> Consumer | None:
        key = (connection_id.strip(), external_entity_id.strip())
        cid = self._by_conn_ext.get(key)
        return None if cid is None else self._by_id.get(cid)

    async def list_by_group(self, group_id: str) -> Sequence[Consumer]:
        clean = group_id.strip()
        rows = [c for c in self._by_id.values() if c.group_id == clean]
        rows.sort(key=lambda c: (not c.is_primary, c.source_connection_id or ""))
        return rows

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[Consumer]:
        clamped = max(1, min(limit, 1000))
        rows = [
            c
            for c in self._by_id.values()
            if c.is_primary
            and c.record_lifecycle_state == EntityRecordLifecycleState.ACTIVE
            and (after_id is None or c.id > after_id.strip())
        ]
        rows.sort(key=lambda c: c.id)
        return rows[:clamped]

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]:
        return Result.ok(self._store(consumer))

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        clean = group_id.strip()
        utc_ts = updated_at_utc.astimezone(UTC)
        count = 0
        for cid, existing in list(self._by_id.items()):
            if existing.group_id == clean:
                self._by_id[cid] = replace(
                    existing,
                    record_lifecycle_state=EntityRecordLifecycleState.DELETED,
                    lifecycle_status=ConsumerLifecycleStatus.PERMANENT_DISCONNECTED,
                    updated_at_utc=utc_ts,
                )
                count += 1
        return Result.ok(count)

    async def reassign_group(
        self,
        *,
        from_group_id: str,
        to_group_id: str,
        updated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        src = from_group_id.strip()
        dst = to_group_id.strip()
        utc_ts = updated_at_utc.astimezone(UTC)
        count = 0
        for cid, existing in list(self._by_id.items()):
            if existing.group_id == src:
                self._by_id[cid] = replace(
                    existing,
                    group_id=dst,
                    is_primary=False,
                    updated_at_utc=utc_ts,
                )
                count += 1
        return Result.ok(count)


__all__ = ["InMemoryConsumerRepo"]

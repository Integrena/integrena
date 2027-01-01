"""SRP unit tests for generic RepositorySyncAdapter in core/platform/entity_sync."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from types import MappingProxyType

import pytest

from entity_map.domain import GemOperation
from entity_sync import (
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    RepositorySyncAdapter,
    SyncableEntityRecord,
)
from seedwork import DomainError, JsonDict, Result

_T0 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


@dataclass(frozen=True)
class _Widget:
    id: str
    code: str
    label: str
    group_id: str
    connection_id: str
    external_id: str
    is_primary: bool
    state: str = "ACTIVE"


class _InMemoryWidgetRepo:
    def __init__(self) -> None:
        self.items: dict[str, _Widget] = {}

    async def get_by_code(self, code: str) -> _Widget | None:
        for item in self.items.values():
            if item.code == code:
                return item
        return None

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> _Widget | None:
        for item in self.items.values():
            if item.connection_id == connection_id and item.external_id == external_entity_id:
                return item
        return None

    async def upsert(self, item: _Widget) -> Result[_Widget, DomainError]:
        self.items[item.id] = item
        return Result.ok(item)

    async def list_by_group(self, group_id: str) -> Sequence[_Widget]:
        return [i for i in self.items.values() if i.group_id == group_id]

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        _ = updated_at_utc
        count = 0
        for key, item in list(self.items.items()):
            if item.group_id == group_id:
                self.items[key] = replace(item, state="DELETED")
                count += 1
        return Result.ok(count)

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        _ = updated_at_utc
        count = 0
        for key, item in list(self.items.items()):
            if item.group_id == from_group_id:
                self.items[key] = replace(item, group_id=to_group_id)
                count += 1
        return Result.ok(count)

    async def list_primary_page(self, *, after_id: str | None, limit: int) -> Sequence[_Widget]:
        primaries = sorted((i for i in self.items.values() if i.is_primary), key=lambda w: w.id)
        if after_id is not None:
            primaries = [i for i in primaries if i.id > after_id]
        return primaries[:limit]


def _to_record(w: _Widget) -> SyncableEntityRecord:
    return SyncableEntityRecord(
        id=w.id,
        entity_type="WIDGET",
        natural_key=w.code,
        lifecycle_status=w.state,
        record_lifecycle_state=w.state,
        sync_fields={"code": w.code, "label": w.label},
        group_id=w.group_id,
        source_connection_id=w.connection_id,
        external_entity_id=w.external_id,
        is_primary=w.is_primary,
        updated_at_utc=_T0,
    )


def _build_adapter(repo: _InMemoryWidgetRepo) -> RepositorySyncAdapter[_Widget]:
    async def _find_group_id(key: str) -> str | None:
        found = await repo.get_by_code(key)
        return found.group_id if found is not None else None

    def _build_in(
        cmd: EntityCrudInboundCommand,
        group_id: str,
        now_utc: datetime | None,
        existing_id: str | None,
    ) -> Result[_Widget, DomainError]:
        _ = now_utc
        return Result.ok(
            _Widget(
                id=existing_id or f"w-{cmd.external_id}",
                code=cmd.natural_key,
                label=str(cmd.payload.get("label") or ""),
                group_id=group_id,
                connection_id=cmd.connection_id,
                external_id=cmd.external_id,
                is_primary=cmd.is_primary,
            )
        )

    def _build_out(
        intent: EntitySyncOutboundIntent,
        target_external_id: str,
        existing_id: str | None,
        now_utc: datetime,
    ) -> Result[_Widget, DomainError]:
        _ = now_utc
        return Result.ok(
            _Widget(
                id=existing_id or f"w-{target_external_id}",
                code=intent.natural_key,
                label=str(intent.canonical_fields.get("label") or ""),
                group_id=intent.group_id,
                connection_id=intent.target_connection_id,
                external_id=target_external_id,
                is_primary=False,
            )
        )

    def _to_fields(w: _Widget) -> JsonDict:
        return {"code": w.code, "label": w.label}

    return RepositorySyncAdapter(
        entity_type="WIDGET",
        natural_key_field="code",
        all_sync_fields=("code", "label"),
        outbound_endpoints=MappingProxyType({"erp": "/api/v1/widgets"}),
        repo=repo,
        find_group_id=_find_group_id,
        to_record=_to_record,
        to_sync_fields=_to_fields,
        build_inbound=_build_in,
        build_outbound=_build_out,
        persist=repo.upsert,
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_repository_sync_adapter_roundtrips_inbound_outbound_queries() -> None:
    repo = _InMemoryWidgetRepo()
    adapter = _build_adapter(repo)
    cmd = EntityCrudInboundCommand(
        entity_type="WIDGET",
        connection_id="ig_con_1",
        app_slug="erp",
        external_entity="Widget",
        external_id="EXT-1",
        natural_key="W-100",
        operation=GemOperation.CREATE,
        payload={"label": "Primary Widget"},
        trace_id="ig_trc_1",
        source_updated_at_utc=_T0,
        is_primary=True,
    )

    projected = adapter.project_inbound_fields(cmd).unwrap()
    assert projected == {"code": "W-100", "label": "Primary Widget"}

    saved = (
        await adapter.upsert_inbound(cmd, group_id="ig_grp_1", now_utc=_T0, existing_id=None)
    ).unwrap()
    assert saved.natural_key == "W-100"
    assert await adapter.find_group_id_by_natural_key("W-100") == "ig_grp_1"

    intent = EntitySyncOutboundIntent.create(
        intent_id="ig_int_1",
        route_id="ig_rte_1",
        entity_type="WIDGET",
        group_id="ig_grp_1",
        natural_key="W-100",
        operation=GemOperation.CREATE,
        source_connection_id="ig_con_1",
        target_connection_id="ig_con_2",
        target_app_slug="erp",
        target_external_entity="Widget",
        target_external_id=None,
        canonical_fields={"code": "W-100", "label": "Primary Widget"},
        projected_hash="abc123",
        origin_trace_id="ig_trc_1",
        source_updated_at_utc=_T0,
    )
    out_rec = (
        await adapter.upsert_outbound_target(
            intent, target_external_id="ERP-1", existing_id=None, now_utc=_T0
        )
    ).unwrap()
    assert out_rec.source_connection_id == "ig_con_2"
    assert len(await adapter.list_by_group("ig_grp_1")) == 2
    assert len(await adapter.list_page_after(after_id=None, limit=10)) == 1

    row = adapter.serialize_app_row(saved, masked=False)
    assert row.fields == {"code": "W-100", "label": "Primary Widget"}

    assert (
        await adapter.reassign_group(from_group_id="ig_grp_1", to_group_id="ig_grp_2", now_utc=_T0)
    ).unwrap() == 2
    assert (await adapter.tombstone_by_group(group_id="ig_grp_2", now_utc=_T0)).unwrap() == 2

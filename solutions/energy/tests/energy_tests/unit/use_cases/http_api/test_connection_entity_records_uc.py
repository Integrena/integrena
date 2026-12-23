"""Focused SRP unit tests for connection-scoped PlatformEntityCatalogService record queries."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionSpec,
    PlatformConnectionCategory,
    SyncMode,
)
from energy.domain.entity_specs import ENERGY_ENTITY_TABLE_SPECS
from energy.domain.models import (
    CanonicalSyncEntityType,
    ConnectionCategory,
    Premise,
)
from http_api import (
    ConnectionEntityRecordsFilterDto,
    GenericEntityStorePort,
    OrphanCheckItemDto,
    PiiVisibilityMode,
    PlatformEntityCatalogService,
)
from runtime.entity_specs import (
    ColumnDataType,
    EntityColumnSpec,
    EntityStorageTier,
    EntityTableSpec,
    OrphanCheckRule,
)
from seedwork import OpsPage

from ._energy_fakes import InMemoryConnectionRepo, InMemoryEnergyOpsStore
from ._energy_fakes._entity_store_fake import InMemoryEnergyGenericEntityStore

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _StubGenericStore(GenericEntityStorePort):
    def __init__(self, *, source_connection_id: str) -> None:
        self._source_connection_id = source_connection_id
        self.list_calls = 0
        self.detail_calls = 0

    async def count_entities(self, specs: Sequence[EntityTableSpec]) -> Mapping[str, int]:
        return {s.entity_key: 1 for s in specs}

    async def list_rows(
        self,
        spec: EntityTableSpec,
        *,
        query: str | None,
        connection_id: str | None,
        status: str | None,
        extra_filters: Mapping[str, str],
        limit: int,
        offset: int,
    ) -> OpsPage[Mapping[str, object]]:
        _ = (spec, query, connection_id, status, extra_filters, limit, offset)
        self.list_calls += 1
        return OpsPage(
            items=({"id": "rec-1", "source_connection_id": self._source_connection_id},),
            total_count=1,
        )

    async def get_row_by_id(
        self,
        spec: EntityTableSpec,
        *,
        record_id: str,
    ) -> Mapping[str, object] | None:
        _ = spec
        self.detail_calls += 1
        return {"id": record_id, "source_connection_id": self._source_connection_id}

    async def run_orphan_checks(
        self,
        rules: Sequence[OrphanCheckRule],
    ) -> tuple[OrphanCheckItemDto, ...]:
        _ = rules
        return ()


def _make_single_conn_repo(
    *,
    slug: str,
    category: str = PlatformConnectionCategory.GENERIC,
    canonical_type: str = CanonicalSyncEntityType.CONSUMER.value,
) -> tuple[ConnectionSpec, ConnectionEntityConfig, InMemoryConnectionRepo]:
    conn = ConnectionSpec.create(
        slug=slug,
        name=slug.upper(),
        category=category,
        vendor="generic",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://crm.example.com",
        auth_type=ConnectionAuthType.NONE,
        now_utc=_NOW,
    ).unwrap()
    entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="customers",
        canonical_entity_type=canonical_type,
        is_enabled=True,
        sync_mode=SyncMode.MANUAL,
        now_utc=_NOW,
    ).unwrap()
    repo = InMemoryConnectionRepo()
    repo.connections[conn.id] = conn
    repo.entities[entity.id] = entity
    return conn, entity, repo


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_entity_records_resolve_target_when_omitted() -> None:
    conn, entity, conn_repo = _make_single_conn_repo(
        slug="lg-hes-east",
        category=ConnectionCategory.HES,
        canonical_type=CanonicalSyncEntityType.PREMISE.value,
    )
    premise = Premise.create(
        premise_code="PRM-SCOPED",
        source_connection_id=conn.id,
    ).unwrap()
    ops_store = InMemoryEnergyOpsStore(premises=(premise,))
    service = PlatformEntityCatalogService(
        specs=ENERGY_ENTITY_TABLE_SPECS,
        entity_store=InMemoryEnergyGenericEntityStore(ops_store),
        connection_repo=conn_repo,
    )

    list_res = await service.list_connection_entity_records(
        ConnectionEntityRecordsFilterDto(connection_id=conn.id, entity_id=entity.id),
        operator=None,
    )
    assert list_res.is_ok
    assert list_res.unwrap().total_count == 1

    missing_list_res = await service.list_connection_entity_records(
        ConnectionEntityRecordsFilterDto(connection_id="ig_con_missing", entity_id=entity.id),
        operator=None,
    )
    assert missing_list_res.is_err

    detail_res = await service.get_connection_entity_record_detail(
        connection_id=conn.id,
        entity_id=entity.id,
        record_id=premise.id,
        visibility_mode=PiiVisibilityMode.MASKED,
        operator=None,
    )
    assert detail_res.is_ok

    missing_detail_res = await service.get_connection_entity_record_detail(
        connection_id="ig_con_missing",
        entity_id=entity.id,
        record_id=premise.id,
        visibility_mode=PiiVisibilityMode.MASKED,
        operator=None,
    )
    assert missing_detail_res.is_err


@pytest.mark.unit
@pytest.mark.asyncio
async def test_connection_entity_records_uses_injected_entity_store() -> None:
    conn, entity, repo = _make_single_conn_repo(slug="crm-custom")
    spec = EntityTableSpec(
        entity_key="consumers",
        label="Consumers",
        canonical_entity_type=CanonicalSyncEntityType.CONSUMER.value,
        primary_key="id",
        table_name="consumers",
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=False,
        connection_id_column="source_connection_id",
        columns=(EntityColumnSpec("id", "ID", ColumnDataType.STRING, primary=True),),
    )
    store = _StubGenericStore(source_connection_id=conn.id)
    service = PlatformEntityCatalogService(
        specs=(spec,),
        entity_store=store,
        connection_repo=repo,
    )

    desc_res = await service.resolve_connection_entity_descriptor(
        connection_id=conn.id, entity_id=entity.id
    )
    assert desc_res.is_ok

    res = await service.list_connection_entity_records(
        ConnectionEntityRecordsFilterDto(connection_id=conn.id, entity_id=entity.id),
        operator=None,
    )
    assert res.is_ok
    assert store.list_calls == 1
    assert res.unwrap().total_count == 1

    detail_res = await service.get_connection_entity_record_detail(
        connection_id=conn.id,
        entity_id=entity.id,
        record_id="rec-42",
        visibility_mode=PiiVisibilityMode.MASKED,
        operator=None,
    )
    assert detail_res.is_ok
    assert store.detail_calls == 1
    assert detail_res.unwrap().record_id == "rec-42"

"""Unit tests for Consumer record-detail lineage resolution (GEM, Inbound audit, Outbound)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import cast

import pytest

from audit import RawEventAudit, RawEventStatus, SqlAlchemyRawEventAuditRepository
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryTransport,
    SqlAlchemyDeliveryLedgerRepository,
)
from energy.data.read_models._record_detail_consumer import load_consumer_detail
from energy.data.read_models._record_detail_ops import _RecordDetailRepos
from energy.data.repositories import SqlAlchemyOpsReadRepository
from energy.domain.models import Consumer, EnergyEntity
from entity_map import (
    GemLifecycleState,
    GemMatchStatus,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    SqlAlchemyGlobalEntityMapRepository,
)
from entity_map.testing import InMemoryGlobalEntityMapRepository

_NOW = datetime(2026, 12, 31, 12, 0, tzinfo=UTC)


@dataclass
class _FakeRawEventReadRepo:
    items: list[RawEventAudit] = field(default_factory=list)

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return next((e for e in self.items if e.id == event_id), None)

    async def get_by_trace_id(self, trace_id: str) -> RawEventAudit | None:
        return next((e for e in self.items if e.trace_id == trace_id), None)


@dataclass
class _FakeOpsReadRepo:
    consumer: Consumer | None

    async def get_consumer_by_id_or_account(self, clean_id: str) -> Consumer | None:
        if self.consumer is None:
            return None
        if clean_id in (self.consumer.id, self.consumer.account_number):
            return self.consumer
        return None


@dataclass
class _FakeDeliveryReadRepo:
    deliveries: list[DeliveryLedgerEntry]

    async def find_matching_queries(
        self, queries: tuple[str, ...], *, limit: int = 50
    ) -> tuple[DeliveryLedgerEntry, ...]:
        qset = set(queries)
        return tuple(
            d
            for d in self.deliveries
            if (d.entity_id in qset or d.trace_id in qset or d.correlation_id in qset)
        )[:limit]


@pytest.mark.asyncio
async def test_load_consumer_detail_resolves_full_lineage() -> None:
    consumer = Consumer.create(
        account_number="CA-100234",
        full_name="Ramesh Kumar",
        group_id="ig_grp_1",
        source_connection_id="ig_con_sap",
        external_entity_id="SAP-BP-101",
    ).unwrap()
    gem_repo = InMemoryGlobalEntityMapRepository()
    gem = GlobalEntityMapEntry.create(
        group_id="ig_grp_1",
        entity_type=EnergyEntity.CONSUMER.value,
        canonical_row_id=consumer.id,
        connection_id="ig_con_sap",
        external_system="sap_isu",
        external_entity="Consumer",
        external_id="SAP-BP-101",
        natural_key="CA-100234",
        is_origin=True,
        lifecycle_state=GemLifecycleState.ACTIVE,
        match_status=GemMatchStatus.MATCHED,
        sync_status=GemSyncStatus.SYNCED,
        last_operation=GemOperation.CREATE,
        last_trace_id="ig_trc_lineage_1",
        last_event_at_utc=_NOW,
        now_utc=_NOW,
    ).unwrap()
    await gem_repo.upsert(gem)

    raw_audit = RawEventAudit.received(
        source_system="sap_isu",
        event_type="energy.entity_sync.inbound",
        payload_sha256="b" * 64,
        payload_bytes=42,
        received_at_utc=_NOW,
        trace_id="ig_trc_lineage_1",
        correlation_id="CA-100234",
        request_payload_json={"account_number": "CA-100234"},
        status=RawEventStatus.NORMALIZED,
        processed_at_utc=_NOW,
    ).unwrap()

    dlv = DeliveryLedgerEntry.delivered_direct(
        idempotency_key="ig_sync:ig_rte_1:ig_grp_1:CREATE:aaaa",
        target_system="oracle_mdm",
        transport=DeliveryTransport.REST,
        payload_sha256="c" * 64,
        record_count=1,
        delivered_at_utc=_NOW,
        entity_type=EnergyEntity.CONSUMER.value,
        entity_id="ig_grp_1",
        contains_pii=True,
        trace_id="ig_trc_lineage_1",
        correlation_id="ig_trc_lineage_1",
        http_status_code=201,
        request_payload_json={"account_number": "CA-100234"},
    ).unwrap()

    repos = _RecordDetailRepos(
        ops_repo=cast(SqlAlchemyOpsReadRepository, _FakeOpsReadRepo(consumer)),
        delivery_repo=cast(SqlAlchemyDeliveryLedgerRepository, _FakeDeliveryReadRepo([dlv])),
        raw_repo=cast(SqlAlchemyRawEventAuditRepository, _FakeRawEventReadRepo([raw_audit])),
        gem_repo=cast(SqlAlchemyGlobalEntityMapRepository, gem_repo),
    )
    loaded = await load_consumer_detail(repos, consumer.id)
    assert loaded is not None
    assert loaded.trace_id == "ig_trc_lineage_1"
    assert loaded.raw_event is not None and loaded.raw_event.id == raw_audit.id
    assert len(loaded.deliveries) == 1 and loaded.deliveries[0].target_system == "oracle_mdm"
    assert len(loaded.gem_entries) == 1

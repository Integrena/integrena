"""Unit tests for Phase P3 resumable ConnectionEntitySync cursor chunks and queue routing."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import cast

import pytest

from audit import RawEventAudit, RawEventAuditRepositoryPort
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    EntityBatchPage,
    EntityDiscoveryPort,
    SyncRun,
    SyncRunRepositoryPort,
    SyncRunStatus,
    SyncStrategy,
    SyncTriggerType,
)
from connections.domain import PlatformConnectionCategory
from energy.domain.models import EnergyEntity
from energy.mappers.ingestors import (
    EntityRecordIngestorPort,
    EntityRecordIngestorRegistry,
    IngestedRecordRef,
)
from energy.use_cases.master_data_sync.connection_sync_activities import (
    ConnectionEntitySyncActivities,
)
from energy.use_cases.master_data_sync.contracts.connection_entity_sync import (
    ConnectionEntitySyncInput,
)
from energy.use_cases.master_data_sync.workflows.connection_entity_sync import (
    _resolve_sync_task_queue,
)
from seedwork import DomainError, JsonDict, Result
from strace import (
    TraceEvent,
    TraceEventType,
    TraceRecordLink,
    TraceRecordLinkRepositoryPort,
    TraceRepositoryPort,
)

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _ConnRepo:
    def __init__(self, conn: ConnectionSpec, entity: ConnectionEntityConfig) -> None:
        self._conn = conn
        self._entity = entity
        self.cursors: list[str | None] = []

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._conn if connection_id == self._conn.id else None

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return self._entity if entity_id == self._entity.id else None

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        _ = (entity_id, records_synced_delta, synced_at_utc)
        self.cursors.append(checkpoint_cursor)
        return Result.ok(self._entity)


class _RunRepo:
    def __init__(self) -> None:
        self.runs: dict[str, SyncRun] = {}

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        return self.runs.get(run_id)

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        self.runs[run.id] = run
        return Result.ok(run)


class _PaginatedDiscovery:
    def __init__(self, total_pages: int) -> None:
        self._total = total_pages
        self.seen_cursors: list[str | None] = []

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]:
        _ = (endpoint_url, headers)
        self.seen_cursors.append(cursor)
        idx = 0 if cursor is None else int(cursor.removeprefix("p"))
        next_idx = idx + 1
        has_more = next_idx < self._total
        return Result.ok(
            EntityBatchPage(
                entity_name=entity_name,
                records=({"premise_code": f"P-{next_idx}", "address": f"Addr {next_idx}"},),
                next_cursor=f"p{next_idx}" if has_more else None,
                has_more=has_more,
            )
        )


class _OkIngestor:
    @property
    def entity_type(self) -> EnergyEntity:
        return EnergyEntity.PREMISE

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[IngestedRecordRef, DomainError]:
        _ = (correlation_id, now_utc, source_connection_id, source_event_id)
        code = str(record["premise_code"])
        return Result.ok(
            IngestedRecordRef(
                entity_key=EnergyEntity.PREMISE.explorer_key,
                record_id=f"ig_prm_{code}",
                display_key=code,
            )
        )


class _TraceRepo:
    def __init__(self) -> None:
        self.events: list[TraceEvent] = []

    async def save_trace_event(self, event: TraceEvent) -> Result[TraceEvent, DomainError]:
        self.events.append(event)
        return Result.ok(event)


class _LinkRepo:
    def __init__(self) -> None:
        self.saved_count = 0

    async def bulk_upsert(self, links: tuple[TraceRecordLink, ...]) -> Result[int, DomainError]:
        self.saved_count += len(links)
        return Result.ok(len(links))


class _AuditRepo:
    async def get_by_dedup_key(
        self, *, source_system: str, event_type: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        _ = (source_system, event_type, external_dedup_key)
        return None

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        return Result.ok(event)


@pytest.mark.unit
async def test_resumable_sync_chunks_preserve_full_refresh_cursor_across_continuations() -> None:
    conn = ConnectionSpec.create(
        slug="sap-cis",
        name="SAP CIS",
        category=PlatformConnectionCategory.ERP,
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://sap.utility.local",
        auth_type=ConnectionAuthType.NONE,
        now_utc=_NOW,
    ).unwrap()
    entity = ConnectionEntityConfig.create(
        connection_id=conn.id,
        source_entity_name="premises",
        canonical_entity_type=EnergyEntity.PREMISE,
        now_utc=_NOW,
    ).unwrap()

    conn_repo = _ConnRepo(conn, entity)
    run_repo = _RunRepo()
    discovery = _PaginatedDiscovery(total_pages=5)
    trace_repo = _TraceRepo()
    acts = ConnectionEntitySyncActivities(
        connection_repo=cast(ConnectionRepositoryPort, conn_repo),
        sync_run_repo=cast(SyncRunRepositoryPort, run_repo),
        discovery_connector=cast(EntityDiscoveryPort, discovery),
        ingestor_registry=EntityRecordIngestorRegistry(
            (cast(EntityRecordIngestorPort, _OkIngestor()),)
        ),
        trace_repo=cast(TraceRepositoryPort, trace_repo),
        trace_record_link_repo=cast(TraceRecordLinkRepositoryPort, _LinkRepo()),
        raw_event_repo=cast(RawEventAuditRepositoryPort, _AuditRepo()),
        clock=lambda: _NOW,
        max_pages_per_run=2,
    )

    chunk1 = await acts.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
            connection_id=conn.id,
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.MANUAL.value,
            correlation_id="corr-resumable",
            sync_strategy=SyncStrategy.FULL_REFRESH.value,
        )
    )
    assert chunk1.has_more is True
    assert chunk1.next_cursor == "p2"
    assert chunk1.records_fetched == 2
    assert chunk1.records_synced == 2
    assert run_repo.runs[chunk1.sync_run_id].status is SyncRunStatus.RUNNING

    chunk2 = await acts.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
            connection_id=conn.id,
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.MANUAL.value,
            correlation_id="corr-resumable",
            sync_run_id=chunk1.sync_run_id,
            sync_strategy=SyncStrategy.FULL_REFRESH.value,
            trace_id=chunk1.trace_id,
            cursor=chunk1.next_cursor,
            prior_records_fetched=chunk1.records_fetched,
            prior_records_synced=chunk1.records_synced,
            prior_records_failed=chunk1.records_failed,
            chunks_executed=1,
            is_continuation=True,
        )
    )
    assert chunk2.has_more is True
    assert chunk2.next_cursor == "p4"
    assert chunk2.records_fetched == 4
    assert chunk2.records_synced == 4
    assert run_repo.runs[chunk1.sync_run_id].status is SyncRunStatus.RUNNING

    chunk3 = await acts.execute_connection_entity_sync(
        ConnectionEntitySyncInput(
            connection_id=conn.id,
            connection_entity_id=entity.id,
            trigger_type=SyncTriggerType.MANUAL.value,
            correlation_id="corr-resumable",
            sync_run_id=chunk1.sync_run_id,
            sync_strategy=SyncStrategy.FULL_REFRESH.value,
            trace_id=chunk1.trace_id,
            cursor=chunk2.next_cursor,
            prior_records_fetched=chunk2.records_fetched,
            prior_records_synced=chunk2.records_synced,
            prior_records_failed=chunk2.records_failed,
            chunks_executed=2,
            is_continuation=True,
        )
    )
    assert chunk3.has_more is False
    assert chunk3.records_fetched == 5
    assert chunk3.records_synced == 5
    assert run_repo.runs[chunk1.sync_run_id].status is SyncRunStatus.COMPLETED
    assert discovery.seen_cursors == [None, "p1", "p2", "p3", "p4"]
    started_events = [e for e in trace_repo.events if e.event_type == TraceEventType.STARTED.value]
    completed_events = [
        e for e in trace_repo.events if e.event_type == TraceEventType.COMPLETED.value
    ]
    assert len(started_events) == 1
    assert len(completed_events) == 1


@pytest.mark.unit
def test_resolve_sync_task_queue_selects_valid_egress_slug() -> None:
    valid = ConnectionEntitySyncInput(
        connection_id="c1",
        connection_entity_id="e1",
        trigger_type=SyncTriggerType.MANUAL.value,
        correlation_id="corr-1",
        egress_task_queue="egress.sap-cis",
    )
    blank = ConnectionEntitySyncInput(
        connection_id="c1",
        connection_entity_id="e1",
        trigger_type=SyncTriggerType.MANUAL.value,
        correlation_id="corr-1",
        egress_task_queue="   ",
    )
    malformed = ConnectionEntitySyncInput(
        connection_id="c1",
        connection_entity_id="e1",
        trigger_type=SyncTriggerType.MANUAL.value,
        correlation_id="corr-1",
        egress_task_queue="egress.",
    )
    assert _resolve_sync_task_queue(valid) == "egress.sap-cis"
    assert _resolve_sync_task_queue(blank) == "default"
    assert _resolve_sync_task_queue(malformed) == "default"


@pytest.mark.unit
def test_connection_entity_sync_input_rejects_negative_prior_counters() -> None:
    with pytest.raises(ValueError, match="chunks_executed"):
        ConnectionEntitySyncInput(
            "c1", "e1", SyncTriggerType.MANUAL.value, "k1", chunks_executed=-1
        )
    with pytest.raises(ValueError, match="prior_records_fetched"):
        ConnectionEntitySyncInput(
            "c1", "e1", SyncTriggerType.MANUAL.value, "k1", prior_records_fetched=-1
        )
    with pytest.raises(ValueError, match="prior_records_synced"):
        ConnectionEntitySyncInput(
            "c1", "e1", SyncTriggerType.MANUAL.value, "k1", prior_records_synced=-1
        )
    with pytest.raises(ValueError, match="prior_records_failed"):
        ConnectionEntitySyncInput(
            "c1", "e1", SyncTriggerType.MANUAL.value, "k1", prior_records_failed=-1
        )

"""Shared Layer-1 in-memory fakes for Connections, Sync Runs, and Webhooks API tests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import datetime

from audit import RawEventAudit
from connections import (
    ConnectionEntityConfig,
    ConnectionSpec,
    DiscoveredEntitiesResult,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    DiscoverySource,
    DiscoveryStrategy,
    EntityBatchPage,
    SyncRun,
    SyncRunStatus,
)
from seedwork import DomainError, NotFoundError, Result

from ._webhook_test_fakes import InMemoryWebhookEndpointRepo

__all__ = [
    "FakeDiscoveryConnector",
    "FakeSecretProvider",
    "FakeSyncOrchestrator",
    "InMemoryConnectionRepo",
    "InMemoryRawEventRepo",
    "InMemorySyncRunRepo",
    "InMemoryWebhookEndpointRepo",
]


class InMemoryConnectionRepo:
    def __init__(self) -> None:
        self.connections: dict[str, ConnectionSpec] = {}
        self.entities: dict[str, ConnectionEntityConfig] = {}

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return tuple(self.connections.values())

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self.connections.get(connection_id)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return next((c for c in self.connections.values() if c.slug == slug), None)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        self.connections[spec.id] = spec
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        removed = self.connections.pop(connection_id, None) is not None
        for eid in [k for k, v in self.entities.items() if v.connection_id == connection_id]:
            self.entities.pop(eid, None)
        return Result.ok(removed)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        return tuple(e for e in self.entities.values() if e.connection_id == connection_id)

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return tuple(self.entities.values())

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return self.entities.get(entity_id)

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        self.entities[entity.id] = entity
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        existing = self.entities.get(entity_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_ENTITY_NOT_FOUND",
                    message=f"Entity '{entity_id}' not found",
                    remediation_hint="Save entity first",
                )
            )
        updated = replace(
            existing,
            checkpoint_cursor=checkpoint_cursor,
            total_records_synced=existing.total_records_synced + max(0, records_synced_delta),
            last_synced_at_utc=synced_at_utc,
            updated_at_utc=synced_at_utc,
        )
        self.entities[entity_id] = updated
        return Result.ok(updated)

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.entities.pop(entity_id, None) is not None)


class InMemorySyncRunRepo:
    def __init__(self) -> None:
        self.runs: dict[str, SyncRun] = {}

    async def get_run_by_id(self, run_id: str) -> SyncRun | None:
        return self.runs.get(run_id)

    async def save_run(self, run: SyncRun) -> Result[SyncRun, DomainError]:
        self.runs[run.id] = run
        return Result.ok(run)

    async def list_runs_by_connection(
        self, connection_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        _ = connection_id
        return tuple(list(self.runs.values())[offset : offset + limit])

    async def list_runs_by_entity(
        self, connection_entity_id: str, *, limit: int = 50, offset: int = 0
    ) -> tuple[SyncRun, ...]:
        matched = [r for r in self.runs.values() if r.connection_entity_id == connection_entity_id]
        return tuple(matched[offset : offset + limit])

    async def list_active_runs_by_entity(self, connection_entity_id: str) -> tuple[SyncRun, ...]:
        active = {SyncRunStatus.QUEUED, SyncRunStatus.RUNNING}
        return tuple(
            r
            for r in self.runs.values()
            if r.connection_entity_id == connection_entity_id and r.status in active
        )

    async def count_runs_by_connection(self, connection_id: str) -> int:
        _ = connection_id
        return len(self.runs)


class InMemoryRawEventRepo:
    def __init__(self) -> None:
        self.events: list[RawEventAudit] = []

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return next((e for e in self.events if e.id == event_id), None)

    async def get_by_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        return next((e for e in self.events if e.payload_sha256 == payload_sha256), None)

    async def get_by_dedup_key(
        self, *, source_system: str, event_type: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        return next(
            (
                e
                for e in self.events
                if (e.source_system, e.event_type, e.external_dedup_key)
                == (source_system, event_type, external_dedup_key)
            ),
            None,
        )

    async def get_by_source_and_dedup_key(
        self, *, source_system: str, external_dedup_key: str
    ) -> RawEventAudit | None:
        return next(
            (
                e
                for e in self.events
                if (e.source_system, e.external_dedup_key) == (source_system, external_dedup_key)
            ),
            None,
        )

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        for idx, existing in enumerate(self.events):
            if existing.id == event.id:
                self.events[idx] = event
                return Result.ok(event)
        self.events.append(event)
        return Result.ok(event)

    async def save_batch(self, events: Sequence[RawEventAudit]) -> Result[int, DomainError]:
        for ev in events:
            await self.save(ev)
        return Result.ok(len(events))

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[object]
    ) -> Result[int, DomainError]:
        _ = attachments
        return Result.ok(0)


class FakeDiscoveryConnector:
    def __init__(self) -> None:
        self.last_headers: Mapping[str, str] | None = None

    async def test_connection(
        self, endpoint_url: str, *, headers: Mapping[str, str] | None = None
    ) -> Result[str, DomainError]:
        self.last_headers = headers
        return Result.ok(f"HTTP 200 OK ({endpoint_url}/health)")

    async def discover_entities(
        self,
        endpoint_url: str,
        *,
        vendor: str,
        headers: Mapping[str, str] | None = None,
        strategy: DiscoveryStrategy | None = None,
    ) -> Result[DiscoveredEntitiesResult, DomainError]:
        _ = (endpoint_url, vendor, strategy)
        self.last_headers = headers
        mk = DiscoveredEntitySchema
        fld = DiscoveredEntityField
        entities = (
            mk(
                "MeterAssets",
                "meter_asset",
                "meter_serial",
                "Smart meter fleet",
                (fld("meter_serial", "string", False),),
            ),
            mk(
                "ServiceOrders",
                "service_order",
                "external_order_id",
                "CIS orders",
                (fld("external_order_id", "string", False),),
            ),
        )
        return Result.ok(DiscoveredEntitiesResult(DiscoverySource.LIVE_METADATA, entities))

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Result[EntityBatchPage, DomainError]:
        _ = (endpoint_url, cursor, headers)
        return Result.ok(EntityBatchPage(entity_name=entity_name, records=()))


class FakeSyncOrchestrator:
    def __init__(self) -> None:
        self.schedules: dict[str, str] = {}
        self.triggered: list[tuple[str, str, str, str | None]] = []
        self.triggered_strategies: list[str | None] = []
        self.triggered_trace_ids: list[str | None] = []
        self.canceled_workflows: list[str] = []

    async def upsert_sync_schedule(
        self,
        *,
        schedule_id: str,
        connection_id: str,
        connection_entity_id: str,
        schedule_interval: str,
    ) -> Result[str, DomainError]:
        _ = (connection_id, connection_entity_id)
        self.schedules[schedule_id] = schedule_interval
        return Result.ok(schedule_id)

    async def delete_sync_schedule(self, *, schedule_id: str) -> Result[None, DomainError]:
        self.schedules.pop(schedule_id, None)
        return Result.ok(None)

    async def trigger_connection_entity_sync(
        self,
        *,
        connection_id: str,
        connection_entity_id: str,
        trigger_type: str,
        correlation_id: str,
        sync_run_id: str | None = None,
        sync_strategy: str | None = None,
        trace_id: str | None = None,
    ) -> Result[str, DomainError]:
        _ = (correlation_id, sync_run_id)
        self.triggered.append((connection_id, connection_entity_id, trigger_type, None))
        self.triggered_strategies.append(sync_strategy)
        self.triggered_trace_ids.append(trace_id)
        return Result.ok(f"wf-sync-{connection_entity_id}")

    async def cancel_entity_sync(self, *, workflow_id: str) -> Result[None, DomainError]:
        self.canceled_workflows.append(workflow_id)
        return Result.ok(None)


class FakeSecretProvider:
    def __init__(self, secrets: dict[str, str]) -> None:
        self._secrets = secrets

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        val = self._secrets.get(secret_ref)
        if val is not None:
            return Result.ok(val)
        return Result.fail(
            NotFoundError(
                code="SECRET_NOT_FOUND",
                message=f"Secret '{secret_ref}' not found",
                remediation_hint="Configure secret",
            )
        )

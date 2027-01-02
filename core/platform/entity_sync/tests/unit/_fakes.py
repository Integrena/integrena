"""Zero-mock in-memory fakes for platform entity_sync unit tests (100% domain-agnostic)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime

from entity_map.domain import GemOperation
from entity_sync import (
    EntityAppRowDto,
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    ParentEntityRef,
    PiiMaskers,
    SyncableEntityAdapterPort,
    SyncableEntityRecord,
)
from seedwork import DomainError, JsonDict, Result

from ._infra_fakes import (
    ConnectionRepositoryPort,
    InMemoryConnectionRepo,
    InMemoryDeliveryExecutor,
    InMemoryRawEventRepo,
    RawEventAuditRepositoryPort,
    RawEventStatus,
    RecordedOutboundCall,
    RecordingIntentPublisher,
    RecordingOutboundAdapter,
)


class InMemoryGenericEntityAdapter(SyncableEntityAdapterPort):
    """Domain-agnostic in-memory SyncableEntityAdapterPort for pure Root-1 engine tests."""

    def __init__(
        self,
        *,
        entity_type: str = "WIDGET",
        natural_key_field: str = "widget_code",
        contains_pii: bool = False,
        parent_entity_type: str | None = None,
        parent_key_field: str | None = None,
        parent_target_field: str = "parent_external_id",
        endpoints: Mapping[str, str] | None = None,
    ) -> None:
        self._entity_type = entity_type
        self._natural_key_field = natural_key_field
        self._contains_pii = contains_pii
        self._parent_entity_type = parent_entity_type
        self._parent_key_field = parent_key_field
        self._parent_target_field = parent_target_field
        self._endpoints = dict(
            endpoints or {"app_a": "/api/v1/widgets", "app_b": "/api/v1/widgets"}
        )
        self.records: dict[str, SyncableEntityRecord] = {}
        self._by_conn_ext: dict[tuple[str, str], str] = {}
        self._seq = 0
        self.upsert_inbound_calls = 0

    @property
    def entity_type(self) -> str:
        return self._entity_type

    @property
    def natural_key_field(self) -> str:
        return self._natural_key_field

    @property
    def contains_pii(self) -> bool:
        return self._contains_pii

    @property
    def all_sync_fields(self) -> tuple[str, ...]:
        return (self._natural_key_field, "name", "email", "status", "category")

    @property
    def outbound_endpoints(self) -> Mapping[str, str]:
        return self._endpoints

    def extract_parent_ref(self, payload: JsonDict) -> ParentEntityRef | None:
        if self._parent_entity_type is None or self._parent_key_field is None:
            return None
        raw = payload.get(self._parent_key_field)
        if not isinstance(raw, str) or not raw.strip():
            return None
        return ParentEntityRef(
            entity_type=self._parent_entity_type,
            natural_key=raw.strip(),
            target_field_name=self._parent_target_field,
            display_label=self._parent_entity_type.title(),
        )

    def project_inbound_fields(
        self, cmd: EntityCrudInboundCommand
    ) -> Result[JsonDict, DomainError]:
        projected: JsonDict = {self._natural_key_field: cmd.natural_key}
        for key in ("name", "email", "status", "category", self._parent_key_field):
            if key and key in cmd.payload:
                projected[key] = cmd.payload[key]
        return Result.ok(projected)

    async def find_group_id_by_natural_key(self, natural_key: str) -> str | None:
        for rec in self.records.values():
            if rec.natural_key == natural_key and rec.record_lifecycle_state == "ACTIVE":
                return rec.group_id
        return None

    async def get_by_connection_external(
        self, *, connection_id: str, external_id: str
    ) -> SyncableEntityRecord | None:
        rid = self._by_conn_ext.get((connection_id, external_id))
        return None if rid is None else self.records.get(rid)

    async def upsert_inbound(
        self,
        cmd: EntityCrudInboundCommand,
        *,
        group_id: str,
        now_utc: datetime,
        existing_id: str | None,
    ) -> Result[SyncableEntityRecord, DomainError]:
        self.upsert_inbound_calls += 1
        return self._store_record(
            rid=existing_id or self._next_id(),
            natural_key=cmd.natural_key,
            fields=self.project_inbound_fields(cmd).unwrap(),
            operation=cmd.operation,
            group_id=group_id,
            connection_id=cmd.connection_id,
            external_id=cmd.external_id,
            is_primary=cmd.is_primary,
            now_utc=now_utc,
        )

    async def upsert_outbound_target(
        self,
        intent: EntitySyncOutboundIntent,
        *,
        target_external_id: str,
        existing_id: str | None,
        now_utc: datetime,
    ) -> Result[SyncableEntityRecord, DomainError]:
        return self._store_record(
            rid=existing_id or self._next_id(),
            natural_key=intent.natural_key,
            fields=dict(intent.canonical_fields),
            operation=intent.operation,
            group_id=intent.group_id,
            connection_id=intent.target_connection_id,
            external_id=target_external_id,
            is_primary=False,
            now_utc=now_utc,
        )

    def _store_record(
        self,
        *,
        rid: str,
        natural_key: str,
        fields: JsonDict,
        operation: GemOperation,
        group_id: str,
        connection_id: str,
        external_id: str,
        is_primary: bool,
        now_utc: datetime,
    ) -> Result[SyncableEntityRecord, DomainError]:
        is_del = operation is GemOperation.DELETE
        rec = SyncableEntityRecord(
            id=rid,
            entity_type=self._entity_type,
            natural_key=natural_key,
            lifecycle_status="DELETED" if is_del else str(fields.get("status") or "ACTIVE"),
            record_lifecycle_state="DELETED" if is_del else "ACTIVE",
            sync_fields=fields,
            group_id=group_id,
            source_connection_id=connection_id,
            external_entity_id=external_id,
            is_primary=is_primary,
            updated_at_utc=now_utc,
            parent_ref=self.extract_parent_ref(fields),
        )
        self.records[rid] = rec
        self._by_conn_ext[(connection_id, external_id)] = rid
        return Result.ok(rec)

    async def list_by_group(self, group_id: str) -> Sequence[SyncableEntityRecord]:
        return [r for r in self.records.values() if r.group_id == group_id]

    async def tombstone_by_group(
        self, *, group_id: str, now_utc: datetime
    ) -> Result[int, DomainError]:
        count = 0
        for rid, rec in list(self.records.items()):
            if rec.group_id == group_id:
                self.records[rid] = replace(
                    rec,
                    lifecycle_status="DELETED",
                    record_lifecycle_state="DELETED",
                    updated_at_utc=now_utc,
                )
                count += 1
        return Result.ok(count)

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, now_utc: datetime
    ) -> Result[int, DomainError]:
        count = 0
        for rid, rec in list(self.records.items()):
            if rec.group_id == from_group_id:
                self.records[rid] = replace(
                    rec, group_id=to_group_id, is_primary=False, updated_at_utc=now_utc
                )
                count += 1
        return Result.ok(count)

    async def list_page_after(
        self, *, after_id: str | None, limit: int
    ) -> Sequence[SyncableEntityRecord]:
        rows = [
            r
            for r in self.records.values()
            if r.is_primary
            and r.record_lifecycle_state == "ACTIVE"
            and (after_id is None or r.id > after_id)
        ]
        rows.sort(key=lambda r: r.id)
        return rows[:limit]

    def serialize_app_row(
        self, record: SyncableEntityRecord, *, masked: bool, maskers: PiiMaskers | None = None
    ) -> EntityAppRowDto:
        fields: dict[str, str | None] = {}
        for key, val in record.sync_fields.items():
            sval = None if val is None else str(val)
            if masked and self._contains_pii and key in {"name", "email"} and sval is not None:
                if maskers is not None and key == "name":
                    sval = maskers.mask_name(sval)
                elif maskers is not None and key == "email":
                    sval = maskers.mask_email(sval)
                else:
                    sval = "***"
            fields[key] = sval
        return EntityAppRowDto.from_record(record, fields)

    def _next_id(self) -> str:
        self._seq += 1
        return f"ig_rec_{self._seq:04d}"


__all__ = [
    "UTC",
    "ConnectionRepositoryPort",
    "InMemoryConnectionRepo",
    "InMemoryDeliveryExecutor",
    "InMemoryGenericEntityAdapter",
    "InMemoryRawEventRepo",
    "RawEventAuditRepositoryPort",
    "RawEventStatus",
    "RecordedOutboundCall",
    "RecordingIntentPublisher",
    "RecordingOutboundAdapter",
]

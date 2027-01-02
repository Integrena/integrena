"""Hexagonal ports for industry-agnostic Hub-and-Spoke Entity Sync."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from typing import Protocol

from entity_sync.contracts import (
    EntityAppRowDto,
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    ParentEntityRef,
    SyncableEntityRecord,
)
from seedwork import DomainError, JsonDict, Result


@dataclass(frozen=True)
class PiiMaskers:
    """Injected PII masking callbacks so entity adapters stay 100% free of http_api imports."""

    mask_name: Callable[[str], str]
    mask_email: Callable[[str | None], str | None]
    mask_phone: Callable[[str | None], str | None]
    mask_address: Callable[[str | None], str | None]


@dataclass(frozen=True)
class OutboundAdapterReceipt:
    """Normalized HTTP/wire receipt returned by an outbound entity transport adapter."""

    external_id: str
    http_status_code: int
    response_payload_json: JsonDict | None


class EntityOutboundAdapterPort(Protocol):
    """Transport adapter dispatching a normalized outbound sync intent to one external app."""

    async def dispatch_entity(
        self,
        *,
        base_url: str,
        endpoint_path: str,
        intent: EntitySyncOutboundIntent,
        payload_fields: JsonDict,
        auth_headers: Mapping[str, str] | None,
        app_display_name: str | None = None,
    ) -> Result[OutboundAdapterReceipt, DomainError]: ...


class EntitySyncEventPublisherPort(Protocol):
    """Port publishing Step-1 outbound sync intents to Kafka / Outbox with zero HTTP I/O."""

    async def publish_intents(
        self, intents: Sequence[EntitySyncOutboundIntent]
    ) -> Result[int, DomainError]: ...


class SyncableEntityAdapterPort(Protocol):
    """Per-entity canonical persistence, field projection, PII masking, and endpoint contract."""

    @property
    def entity_type(self) -> str: ...

    @property
    def natural_key_field(self) -> str: ...

    @property
    def contains_pii(self) -> bool: ...

    @property
    def all_sync_fields(self) -> tuple[str, ...]: ...

    @property
    def outbound_endpoints(self) -> Mapping[str, str]: ...

    def extract_parent_ref(self, payload: JsonDict) -> ParentEntityRef | None: ...

    def project_inbound_fields(
        self, cmd: EntityCrudInboundCommand
    ) -> Result[JsonDict, DomainError]: ...

    async def find_group_id_by_natural_key(self, natural_key: str) -> str | None: ...

    async def get_by_connection_external(
        self, *, connection_id: str, external_id: str
    ) -> SyncableEntityRecord | None: ...

    async def upsert_inbound(
        self,
        cmd: EntityCrudInboundCommand,
        *,
        group_id: str,
        now_utc: datetime,
        existing_id: str | None,
    ) -> Result[SyncableEntityRecord, DomainError]: ...

    async def upsert_outbound_target(
        self,
        intent: EntitySyncOutboundIntent,
        *,
        target_external_id: str,
        existing_id: str | None,
        now_utc: datetime,
    ) -> Result[SyncableEntityRecord, DomainError]: ...

    async def list_by_group(self, group_id: str) -> Sequence[SyncableEntityRecord]: ...

    async def tombstone_by_group(
        self, *, group_id: str, now_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, now_utc: datetime
    ) -> Result[int, DomainError]: ...

    async def list_page_after(
        self, *, after_id: str | None, limit: int
    ) -> Sequence[SyncableEntityRecord]: ...

    def serialize_app_row(
        self,
        record: SyncableEntityRecord,
        *,
        masked: bool,
        maskers: PiiMaskers | None = None,
    ) -> EntityAppRowDto: ...


SyncableEntityRegistry = Mapping[str, SyncableEntityAdapterPort]


def build_syncable_entity_registry(
    adapters: Sequence[SyncableEntityAdapterPort],
) -> SyncableEntityRegistry:
    """Build an immutable ``entity_type -> adapter`` registry, failing closed on duplicates."""
    by_type: dict[str, SyncableEntityAdapterPort] = {}
    for adapter in adapters:
        clean_type = adapter.entity_type.strip().upper()
        if not clean_type:
            raise ValueError("SyncableEntityAdapterPort.entity_type must be non-empty.")
        if clean_type in by_type:
            raise ValueError(f"Duplicate SyncableEntityAdapterPort for entity_type '{clean_type}'.")
        by_type[clean_type] = adapter
    return MappingProxyType({k: by_type[k] for k in sorted(by_type)})


__all__ = [
    "EntityOutboundAdapterPort",
    "EntitySyncEventPublisherPort",
    "OutboundAdapterReceipt",
    "PiiMaskers",
    "SyncableEntityAdapterPort",
    "SyncableEntityRegistry",
    "build_syncable_entity_registry",
]

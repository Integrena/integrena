"""Hexagonal ports for Hub-and-Spoke Entity Sync outbound dispatch and intent publishing."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

from energy.use_cases.entity_sync.contracts import EntitySyncOutboundIntent
from seedwork import DomainError, JsonDict, Result


@dataclass(frozen=True)
class OutboundAdapterReceipt:
    """Normalized HTTP/wire receipt returned by a target app outbound adapter."""

    external_id: str
    http_status_code: int
    response_payload_json: JsonDict | None


class EntityOutboundAdapterPort(Protocol):
    """OCP vendor adapter dispatching canonical Consumer CRUD to one target external app."""

    @property
    def app_slug(self) -> str: ...

    async def dispatch_consumer(
        self,
        *,
        base_url: str,
        intent: EntitySyncOutboundIntent,
        auth_headers: Mapping[str, str] | None,
    ) -> Result[OutboundAdapterReceipt, DomainError]: ...


class EntitySyncEventPublisherPort(Protocol):
    """Port publishing Step-1 outbound sync intents to Kafka / Outbox with zero HTTP I/O."""

    async def publish_intents(
        self, intents: Sequence[EntitySyncOutboundIntent]
    ) -> Result[int, DomainError]: ...


__all__ = [
    "EntityOutboundAdapterPort",
    "EntitySyncEventPublisherPort",
    "OutboundAdapterReceipt",
]

"""Zero-mock infrastructure fakes for platform entity_sync unit tests."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from audit import RawEventAudit, RawEventAuditRepositoryPort, RawEventStatus
from connections import ConnectionRepositoryPort, ConnectionSpec
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryLedgerIdPrefix,
    DeliveryReceipt,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from entity_sync import (
    EntityOutboundAdapterPort,
    EntitySyncEventPublisherPort,
    EntitySyncOutboundIntent,
    OutboundAdapterReceipt,
)
from seedwork import DomainError, JsonDict, Result, generate_id


class RecordingIntentPublisher(EntitySyncEventPublisherPort):
    def __init__(self) -> None:
        self.published: list[EntitySyncOutboundIntent] = []

    async def publish_intents(
        self, intents: Sequence[EntitySyncOutboundIntent]
    ) -> Result[int, DomainError]:
        self.published.extend(intents)
        return Result.ok(len(intents))


@dataclass
class RecordedOutboundCall:
    intent: EntitySyncOutboundIntent
    endpoint_url: str
    payload: JsonDict
    target_external_id: str | None


class RecordingOutboundAdapter(EntityOutboundAdapterPort):
    def __init__(
        self,
        *,
        fail_with: DomainError | None = None,
        status_code: int = 200,
    ) -> None:
        self.calls: list[RecordedOutboundCall] = []
        self.fail_with = fail_with
        self.status_code = status_code
        self._seq = 0

    async def dispatch_entity(
        self,
        *,
        base_url: str,
        endpoint_path: str,
        intent: EntitySyncOutboundIntent,
        payload_fields: JsonDict,
        auth_headers: Mapping[str, str] | None,
        app_display_name: str | None = None,
    ) -> Result[OutboundAdapterReceipt, DomainError]:
        _ = (auth_headers, app_display_name)
        self.calls.append(
            RecordedOutboundCall(
                intent=intent,
                endpoint_url=f"{base_url.rstrip('/')}{endpoint_path}",
                payload=dict(payload_fields),
                target_external_id=intent.target_external_id,
            )
        )
        if self.fail_with is not None:
            return Result.fail(self.fail_with)
        self._seq += 1
        ext_id = intent.target_external_id or f"EXT-{self._seq:04d}"
        return Result.ok(OutboundAdapterReceipt(ext_id, self.status_code, {"id": ext_id}))


class InMemoryConnectionRepo:
    def __init__(self, connections: Sequence[ConnectionSpec] = ()) -> None:
        self._by_id = {c.id: c for c in connections}

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._by_id.get(connection_id)


class InMemoryRawEventRepo:
    def __init__(self) -> None:
        self.events: list[RawEventAudit] = []

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.events.append(event)
        return Result.ok(event)

    async def save_batch(
        self, events: Sequence[RawEventAudit]
    ) -> Result[tuple[RawEventAudit, ...], DomainError]:
        self.events.extend(events)
        return Result.ok(tuple(events))

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return next((e for e in self.events if e.id == event_id), None)

    async def get_by_payload_sha256(self, payload_sha256: str) -> RawEventAudit | None:
        return next((e for e in self.events if e.payload_sha256 == payload_sha256), None)


class InMemoryDeliveryExecutor(DeliveryExecutorPort):
    def __init__(self) -> None:
        self.requests: list[DeliveryExecutionRequest] = []
        self._receipts: dict[str, DeliveryReceipt] = {}

    async def execute(
        self,
        request: DeliveryExecutionRequest,
        send_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        self.requests.append(request)
        if request.idempotency_key in self._receipts:
            return Result.ok(self._receipts[request.idempotency_key])
        res = await send_fn()
        if res.is_err:
            return Result.fail(res.unwrap_err().error)
        out = res.unwrap()
        receipt = DeliveryReceipt(
            delivery_ledger_id=generate_id(DeliveryLedgerIdPrefix.DELIVERY_LEDGER),
            idempotency_key=request.idempotency_key,
            target_system=request.target_system,
            transport=request.transport,
            external_ack_id=out.external_ack_id,
            http_status_code=out.http_status_code,
            delivered_at_utc=datetime(2027, 1, 1, 12, 0, tzinfo=UTC),
            response_payload_json=out.response_payload_json,
        )
        self._receipts[request.idempotency_key] = receipt
        return Result.ok(receipt)


__all__ = [
    "UTC",
    "ConnectionRepositoryPort",
    "InMemoryConnectionRepo",
    "InMemoryDeliveryExecutor",
    "InMemoryRawEventRepo",
    "RawEventAuditRepositoryPort",
    "RawEventStatus",
    "RecordedOutboundCall",
    "RecordingIntentPublisher",
    "RecordingOutboundAdapter",
]

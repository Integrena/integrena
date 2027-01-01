"""Typed in-memory Port fakes for the 4-App GridTwin Entity Sync E2E harness."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import replace
from datetime import UTC, datetime

from connections import ConnectionSpec
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryLedgerIdPrefix,
    DeliveryReceipt,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy.domain.models import (
    Consumer,
    ConsumerRecordLifecycleState,
    ConsumerRepositoryPort,
)
from energy.use_cases.entity_sync.contracts import (
    ENTITY_SYNC_OUTBOUND_TOPIC,
    EntitySyncOutboundIntent,
)
from energy.use_cases.entity_sync.ports import EntitySyncEventPublisherPort
from pubsub.domain import ReceivedMessage
from seedwork import DomainError, Result, generate_id

FIXED_NOW = datetime(2026, 12, 31, 12, 0, 0, tzinfo=UTC)


class InMemoryGridTwinConsumerRepo(ConsumerRepositoryPort):
    def __init__(self) -> None:
        self._by_id: dict[str, Consumer] = {}

    async def get_by_id(self, consumer_id: str) -> Consumer | None:
        return self._by_id.get(consumer_id)

    async def get_by_account_number(self, account_number: str) -> Consumer | None:
        matches = sorted(
            (
                c
                for c in self._by_id.values()
                if c.account_number == account_number
                and c.record_lifecycle_state is ConsumerRecordLifecycleState.ACTIVE
            ),
            key=lambda c: (not c.is_primary, c.id),
        )
        return matches[0] if matches else None

    async def get_by_account_numbers(self, account_numbers: Sequence[str]) -> dict[str, Consumer]:
        return {
            a: found
            for a in account_numbers
            if (found := await self.get_by_account_number(a)) is not None
        }

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> Consumer | None:
        return next(
            (
                c
                for c in self._by_id.values()
                if c.source_connection_id == connection_id
                and c.external_entity_id == external_entity_id
            ),
            None,
        )

    async def list_by_group(self, group_id: str) -> Sequence[Consumer]:
        return sorted(
            (c for c in self._by_id.values() if c.group_id == group_id),
            key=lambda c: (not c.is_primary, c.source_connection_id or ""),
        )

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[Consumer]:
        rows = sorted(
            (
                c
                for c in self._by_id.values()
                if c.is_primary
                and c.record_lifecycle_state is ConsumerRecordLifecycleState.ACTIVE
                and (not after_id or c.id > after_id)
            ),
            key=lambda c: c.id,
        )
        return rows[:limit]

    async def upsert(self, consumer: Consumer) -> Result[Consumer, DomainError]:
        self._by_id[consumer.id] = consumer
        return Result.ok(consumer)

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        matched = [c for c in self._by_id.values() if c.group_id == group_id]
        for item in matched:
            self._by_id[item.id] = replace(
                item,
                record_lifecycle_state=ConsumerRecordLifecycleState.DELETED,
                updated_at_utc=updated_at_utc,
            )
        return Result.ok(len(matched))


class InMemoryGridTwinDeliveryExecutor(DeliveryExecutorPort):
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
            delivered_at_utc=FIXED_NOW,
            response_payload_json=out.response_payload_json,
        )
        self._receipts[request.idempotency_key] = receipt
        return Result.ok(receipt)


class TopicQueuePublisher(EntitySyncEventPublisherPort):
    """Captures Step-1 outbound intents as real serialized Kafka ReceivedMessage bytes."""

    def __init__(self) -> None:
        self.pending_messages: list[ReceivedMessage] = []
        self.all_intents: list[EntitySyncOutboundIntent] = []

    async def publish_intents(
        self, intents: Sequence[EntitySyncOutboundIntent]
    ) -> Result[int, DomainError]:
        for idx, intent in enumerate(intents):
            self.all_intents.append(intent)
            self.pending_messages.append(
                ReceivedMessage(
                    topic=ENTITY_SYNC_OUTBOUND_TOPIC,
                    ack_token=f"out_tok_{len(self.all_intents)}_{idx}",
                    key=intent.group_id,
                    payload_bytes=json.dumps(intent.to_json_dict(), sort_keys=True).encode("utf-8"),
                    headers={"x-integrena-origin-trace-id": intent.origin_trace_id},
                    timestamp_utc=FIXED_NOW,
                    message_id=intent.intent_id,
                )
            )
        return Result.ok(len(intents))

    def drain(self) -> list[ReceivedMessage]:
        batch = list(self.pending_messages)
        self.pending_messages.clear()
        return batch


class ConnectionDirectory:
    def __init__(self, specs: Sequence[ConnectionSpec]) -> None:
        self._by_id = {c.id: c for c in specs}

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._by_id.get(connection_id)

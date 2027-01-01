"""Protocol-compliant in-memory fakes for Consumer 2-Way CRUD Entity Sync unit tests."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
)
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryLedgerIdPrefix,
    DeliveryReceipt,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy.use_cases.entity_sync.contracts import EntitySyncOutboundIntent
from energy.use_cases.entity_sync.ports import (
    EntityOutboundAdapterPort,
    EntitySyncEventPublisherPort,
    OutboundAdapterReceipt,
)
from seedwork import DomainError, JsonDict, Result, UpstreamFailureError, generate_id

FIXED_NOW = datetime(2026, 12, 31, 10, 0, 0, tzinfo=UTC)


def make_discom_connection(
    *,
    conn_id: str,
    slug: str,
    name: str,
    vendor: str,
    category: str = "CIS_ERP",
) -> ConnectionSpec:
    spec = ConnectionSpec.create(
        slug=slug,
        name=name,
        category=category,
        vendor=vendor,
        protocol=ConnectionProtocol.REST,
        endpoint_url=f"https://{slug}.discom.internal",
        auth_type=ConnectionAuthType.NONE,
        now_utc=FIXED_NOW,
    ).unwrap()
    return replace(spec, id=conn_id)


class RecordingIntentPublisher(EntitySyncEventPublisherPort):
    """Records all outbound fan-out intents published by Step 1."""

    def __init__(self) -> None:
        self.published: list[EntitySyncOutboundIntent] = []

    async def publish_intents(
        self, intents: Sequence[EntitySyncOutboundIntent]
    ) -> Result[int, DomainError]:
        self.published.extend(intents)
        return Result.ok(len(intents))


class FakeOutboundAdapter(EntityOutboundAdapterPort):
    """Deterministic target-app outbound adapter with injectable per-call failure mode."""

    def __init__(
        self,
        *,
        app_slug: str,
        external_id_prefix: str,
        fail_with_error: DomainError | None = None,
    ) -> None:
        self._app_slug = app_slug
        self._prefix = external_id_prefix
        self.fail_with_error = fail_with_error
        self.calls: list[EntitySyncOutboundIntent] = []

    @property
    def app_slug(self) -> str:
        return self._app_slug

    async def dispatch_consumer(
        self,
        *,
        base_url: str,
        intent: EntitySyncOutboundIntent,
        auth_headers: Mapping[str, str] | None,
    ) -> Result[OutboundAdapterReceipt, DomainError]:
        _ = (base_url, auth_headers)
        self.calls.append(intent)
        if self.fail_with_error is not None:
            return Result.fail(self.fail_with_error)
        ext_id = intent.target_external_id or f"{self._prefix}-{len(self.calls):03d}"
        resp: JsonDict = {"id": ext_id, "status": "OK"}
        return Result.ok(
            OutboundAdapterReceipt(
                external_id=ext_id,
                http_status_code=200,
                response_payload_json=resp,
            )
        )


class InMemoryDeliveryExecutor(DeliveryExecutorPort):
    """In-memory Two-Phase DeliveryExecutorPort tracking requests and idempotency replays."""

    def __init__(self) -> None:
        self.requests: list[DeliveryExecutionRequest] = []
        self._delivered_by_key: dict[str, DeliveryReceipt] = {}

    async def execute(
        self,
        request: DeliveryExecutionRequest,
        send_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        self.requests.append(request)
        existing = self._delivered_by_key.get(request.idempotency_key)
        if existing is not None:
            return Result.ok(existing)
        outcome_res = await send_fn()
        if outcome_res.is_err:
            return Result.fail(outcome_res.unwrap_err().error)
        outcome = outcome_res.unwrap()
        receipt = DeliveryReceipt(
            delivery_ledger_id=generate_id(DeliveryLedgerIdPrefix.DELIVERY_LEDGER),
            idempotency_key=request.idempotency_key,
            target_system=request.target_system,
            transport=request.transport,
            external_ack_id=outcome.external_ack_id,
            http_status_code=outcome.http_status_code,
            delivered_at_utc=FIXED_NOW,
            response_payload_json=outcome.response_payload_json,
        )
        self._delivered_by_key[request.idempotency_key] = receipt
        return Result.ok(receipt)


class SimpleConnectionLookup:
    """Minimal ConnectionRepositoryPort lookup subset for unit tests."""

    def __init__(self, connections: Sequence[ConnectionSpec]) -> None:
        self._by_id = {c.id: c for c in connections}

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return self._by_id.get(connection_id)


def make_upstream_503_error(app_slug: str) -> UpstreamFailureError:
    return UpstreamFailureError(
        code="UPSTREAM_HTTP_503",
        message=f"Target app '{app_slug}' returned HTTP 503.",
        remediation_hint="Retry via 1-click Replay.",
    )

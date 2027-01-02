"""Typed in-memory RuntimeContext, reader, and policy fakes for Profile Read tests (zero mocks)."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast

from connections import (
    ConnectionAuthType,
    ConnectionSpec,
    ConnectionStatus,
    JsonBatchMessage,
    ResolvedConnectionAuth,
)
from connectors.runtime.rest_query import (
    RestWireQueryClientPort,
    WireQueryRequest,
    WireQueryResponse,
)
from correlation import (
    WorkflowLink,
    WorkflowLinkErrorCode,
    WorkflowLinkKind,
    WorkflowLinkRepositoryPort,
    WorkflowLinkStatus,
)
from delivery_ledger import DeliveryReceipt, DeliveryTransport
from energy.domain.models import (
    MeterAsset,
    MeterHesBinding,
)
from policies.domain import Policy
from runtime.worker import RuntimeContext
from seedwork import (
    ConnectionProtocol,
    DomainError,
    JsonDict,
    JsonValue,
    Result,
    TransientError,
)
from storage.bronze import BronzeArchiveReceipt
from storage.ports import StorageLayer, build_partitioned_key

from ._fakes_repo import InMemoryProfileReadRepo

T0_UTC = datetime(2026, 10, 15, 4, 30, 0, tzinfo=UTC)


@dataclass
class PublishedKafkaRecord:
    topic: str
    key: str
    idempotency_key: str
    entity_type: str | None
    entity_id: str | None
    contains_pii: bool
    payload_bytes: bytes
    correlation_id: str | None = None


class FakeProfileRuntimeContext:
    """Minimal typed RuntimeContext fake for executor & activity unit tests."""

    def __init__(
        self,
        *,
        clock: Callable[[], datetime] = lambda: T0_UTC,
        hes_conn: ConnectionSpec | None = None,
        kafka_conn: ConnectionSpec | None = None,
        publish_error: DomainError | None = None,
        policy_repo: object | None = None,
        workflow_link_repo: WorkflowLinkRepositoryPort | None = None,
        raw_event_repo: object | None = None,
        object_storage: object | None = None,
        connection_repo: object | None = None,
        delivery_ledger_repo: object | None = None,
        trace_record_link_repo: object | None = None,
    ) -> None:
        self.clock = clock
        self.trace_record_link_repo = trace_record_link_repo
        self._hes_conn = hes_conn or ConnectionSpec(
            id="ig_con_hes1",
            slug="zonos-primary",
            name="ZONOS HES",
            category="HES",
            vendor="zonos",
            protocol=ConnectionProtocol.REST,
            endpoint_url="https://zonos.internal",
            auth_type=ConnectionAuthType.NONE,
            status=ConnectionStatus.ACTIVE,
        )
        self._kafka_conn = kafka_conn
        self._publish_error = publish_error
        self.policy_repo = policy_repo
        self.workflow_link_repo = workflow_link_repo
        self.raw_event_repo = raw_event_repo
        self.object_storage = object_storage
        self.connection_repo = connection_repo
        self.delivery_ledger_repo = delivery_ledger_repo
        self.workflow_index_repo: object | None = None
        self.stream_audit_tap: object | None = None
        self.bronze_writes: list[tuple[str, str, bytes]] = []
        self.kafka_publishes: list[PublishedKafkaRecord] = []
        self.message_publisher = self

    def as_runtime_context(self) -> RuntimeContext:
        return cast(RuntimeContext, self)

    async def find_connection(
        self, **_kwargs: object
    ) -> Result[ConnectionSpec | None, DomainError]:
        return Result.ok(self._kafka_conn)

    async def resolve_connection(self, **_kwargs: object) -> Result[ConnectionSpec, DomainError]:
        return Result.ok(self._hes_conn)

    async def resolve_http_auth(
        self, _conn: ConnectionSpec
    ) -> Result[ResolvedConnectionAuth, DomainError]:
        return Result.ok(ResolvedConnectionAuth(headers={"Authorization": "Bearer test"}))

    async def archive_bronze(
        self, *, stream_name: str, batch_id: str, payload_bytes: bytes
    ) -> Result[BronzeArchiveReceipt, DomainError]:
        key_res = build_partitioned_key(
            layer=StorageLayer.BRONZE,
            stream_name=stream_name,
            batch_id=batch_id,
            extension="json",
            partition_date_utc=self.clock(),
        )
        if key_res.is_err:
            return Result.fail(key_res.unwrap_err())
        self.bronze_writes.append((stream_name, batch_id, payload_bytes))
        return Result.ok(
            BronzeArchiveReceipt(
                uri=f"s3://bronze/{key_res.unwrap()}",
                payload_sha256="a" * 64,
                payload_bytes=len(payload_bytes),
            )
        )

    async def publish_kafka_idempotent(
        self,
        *,
        topic: str,
        key: str,
        event_type: str,
        idempotency_key: str,
        target_system: str,
        record_count: int,
        payload_bytes: bytes,
        entity_type: str | None = None,
        entity_id: str | None = None,
        contains_pii: bool = True,
        connection: ConnectionSpec | None = None,
        audit_payload_json: JsonValue | None = None,
        correlation_id: str | None = None,
    ) -> Result[DeliveryReceipt, DomainError]:
        _ = (event_type, record_count, connection, audit_payload_json)
        if self._publish_error is not None:
            return Result.fail(self._publish_error)
        self.kafka_publishes.append(
            PublishedKafkaRecord(
                topic=topic,
                key=key,
                idempotency_key=idempotency_key,
                entity_type=entity_type,
                entity_id=entity_id,
                contains_pii=contains_pii,
                payload_bytes=payload_bytes,
                correlation_id=correlation_id,
            )
        )
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id=f"ig_dlv_{len(self.kafka_publishes)}",
                idempotency_key=idempotency_key,
                target_system=target_system,
                transport=DeliveryTransport.KAFKA,
                external_ack_id="ack-1",
                http_status_code=None,
            )
        )

    async def publish_json_batch(
        self,
        *,
        messages: Sequence[JsonBatchMessage],
        connection: ConnectionSpec | None = None,
    ) -> Result[tuple[str, ...], DomainError]:
        _ = connection
        if self._publish_error is not None:
            return Result.fail(self._publish_error)
        ids: list[str] = []
        for idx, msg in enumerate(messages):
            self.kafka_publishes.append(
                PublishedKafkaRecord(
                    topic=msg.topic,
                    key=msg.key,
                    idempotency_key=f"batch:{idx}:{msg.key}",
                    entity_type=None,
                    entity_id=None,
                    contains_pii=False,
                    payload_bytes=msg.payload_bytes,
                    correlation_id=msg.correlation_id,
                )
            )
            ids.append(f"msg-{len(self.kafka_publishes)}")
        return Result.ok(tuple(ids))

    async def register_outbound_correlation(
        self,
        *,
        module_name: str,
        root_workflow_id: str,
        parent_workflow_id: str,
        parent_workflow_type: str,
        child_workflow_type: str,
        correlation_key: str,
        secondary_key: str | None = None,
        item_label: str | None = None,
        waiting_on_label: str | None = None,
        root_trace_id: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
        expires_at_utc: datetime | None = None,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        if self.workflow_link_repo is None:
            return Result.fail(
                TransientError(
                    code=WorkflowLinkErrorCode.UNAVAILABLE.value,
                    message="workflow_link_repo is not wired.",
                    remediation_hint="Wire workflow_link_repo on FakeProfileRuntimeContext.",
                )
            )
        ts = now_utc or self.clock()
        link = WorkflowLink.create(
            module_name=module_name,
            root_workflow_id=root_workflow_id,
            parent_workflow_id=parent_workflow_id,
            parent_workflow_type=parent_workflow_type,
            child_workflow_type=child_workflow_type,
            link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
            status=WorkflowLinkStatus.WAITING,
            correlation_key=correlation_key,
            secondary_key=secondary_key,
            item_label=item_label,
            waiting_on_label=waiting_on_label,
            root_trace_id=root_trace_id,
            connection_id=connection_id,
            vendor=vendor,
            expires_at_utc=expires_at_utc,
            clock=lambda: ts,
        )
        reg_fn = self.workflow_link_repo.register_links
        res: Result[int, DomainError] = await reg_fn((link,))
        return res


class FakeHesProfileClient(RestWireQueryClientPort):
    """Deterministic fake implementing Root-2 ``RestWireQueryClientPort``."""

    def __init__(
        self,
        *,
        vendor_key: str = "zonos",
        outcome: Result[WireQueryResponse, DomainError],
        on_call: Callable[[], None] | None = None,
    ) -> None:
        self._vendor_key = vendor_key
        self._outcome = outcome
        self._on_call = on_call
        self.calls: list[dict[str, object]] = []

    @property
    def vendor_key(self) -> str:
        return self._vendor_key

    async def execute_query(
        self,
        *,
        base_url: str,
        request: WireQueryRequest,
    ) -> Result[WireQueryResponse, DomainError]:
        self.calls.append(
            {
                "base_url": base_url,
                "destination": request.destination,
                "hes_device_id": request.target_id,
                "profile_obis_canonical": request.resource_code,
                "start_utc": request.start_utc,
                "end_utc": request.end_utc,
                "timeout_seconds": request.timeout_seconds,
                "auth_headers": request.auth_headers,
            }
        )
        if self._on_call is not None:
            self._on_call()
        return self._outcome


def sample_zonos_envelope(
    *, captured_at: str = "2026-10-14T12:00:00Z", value: float = 1234.5
) -> JsonDict:
    """Return a valid ZONOS wire envelope accepted by pure ZonosProfilePayloadMapper."""
    return {
        "success": True,
        "value": [
            {
                "capturedAt": captured_at,
                "meteredValues": [
                    {
                        "registerId": "1-0:1.8.0*255",
                        "value": value,
                        "unit": "kWh",
                        "measuredAt": captured_at,
                    }
                ],
            }
        ],
    }


class StubPolicyRepo:
    """Minimal in-memory ``PolicyRepositoryPort`` stub for policy resolution tests."""

    def __init__(self, policies: Mapping[str, Policy] | None = None) -> None:
        self._policies = dict(policies or {})

    async def get_by_key(self, policy_key: str) -> Policy | None:
        return self._policies.get(policy_key)


class StubBindingRepo:
    def __init__(self, bindings: Mapping[str, MeterHesBinding] | None = None) -> None:
        self._bindings = dict(bindings or {})

    async def get_by_serials(self, serials: Sequence[str]) -> dict[str, MeterHesBinding]:
        return {s: self._bindings[s] for s in serials if s in self._bindings}


class StubAssetRepo:
    def __init__(self, assets: Mapping[str, MeterAsset] | None = None) -> None:
        self._assets = dict(assets or {})

    async def get_current_by_serials(self, serials: Sequence[str]) -> dict[str, MeterAsset]:
        return {s: self._assets[s] for s in serials if s in self._assets}


def sample_valid_request_body(**overrides: JsonValue) -> JsonDict:
    body: JsonDict = {
        "requestId": "REQ-100",
        "requestTimestamp": "2026-10-15T10:00:00",
        "sourceSystem": "ORACLE_MDMS",
        "profileType": "PROFILES",
        "profileName": "DAILY_LOAD_PROFILE",
        "commandTo": "HESDB",
        "priority": "NORMAL",
        "startDate": "2026-10-14T00:00:00",
        "endDate": "2026-10-15T00:00:00",
        "expiryTimestamp": "2026-10-15T18:00:00",
        "retryInterval": 15,
        "retryIntervalconfig": "mins",
        "retryCount": "2",
        "devices": [{"deviceId": "MTR-1001", "trackingId": "TRK-1"}],
    }
    body.update(overrides)
    return body


__all__ = [
    "T0_UTC",
    "FakeHesProfileClient",
    "FakeProfileRuntimeContext",
    "InMemoryProfileReadRepo",
    "PublishedKafkaRecord",
    "StubAssetRepo",
    "StubBindingRepo",
    "StubPolicyRepo",
    "sample_valid_request_body",
    "sample_zonos_envelope",
]

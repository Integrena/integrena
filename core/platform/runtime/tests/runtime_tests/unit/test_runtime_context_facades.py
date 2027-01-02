"""Unit tests for RuntimeContext ergonomic worker facades."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from typing import cast

import pytest

from audit import RawEventAuditRepositoryPort
from config import RuntimeSettings
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionStatus,
    JsonMessagePublisherPort,
    SyncRunRepositoryPort,
)
from database import SessionProviderPort
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryLedgerRepositoryPort,
    DeliveryReceipt,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from entity_map import GlobalEntityMapRepositoryPort
from http_client import HttpClientPort, SoapClientPort
from runtime.worker import RuntimeContext
from secret_store import SecretProviderPort
from seedwork import DomainError, Result
from storage import ClaimCheckPort, CompressionCodec, ObjectStoragePort, StorageLayer


class _FakeConnRepo:
    def __init__(self, conns: tuple[ConnectionSpec, ...]) -> None:
        self._conns = conns

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return self._conns


class _FakeSecretProvider:
    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        return Result.ok(f"token-for-{secret_ref}")


class _FakeStorage:
    def __init__(self) -> None:
        self.last_partition_date: datetime | None = None

    async def put_partitioned(
        self,
        *,
        layer: StorageLayer,
        stream_name: str,
        batch_id: str,
        data: bytes,
        extension: str,
        compression: CompressionCodec = CompressionCodec.NONE,
        content_type: str = "application/octet-stream",
        partition_date_utc: datetime | None = None,
    ) -> Result[str, DomainError]:
        self.last_partition_date = partition_date_utc
        return Result.ok(f"s3://cell/{layer.value}/{stream_name}/{batch_id}.{extension}")


class _FakePublisher:
    def __init__(self) -> None:
        self.last_payload: bytes | None = None

    async def publish_json(
        self,
        *,
        topic: str,
        key: str,
        payload_bytes: bytes,
        correlation_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        event_type: str = "platform.command",
        connection: ConnectionSpec | None = None,
    ) -> Result[str, DomainError]:
        self.last_payload = payload_bytes
        return Result.ok("msg-99")


class _FakeDeliveryExecutor:
    async def execute(
        self,
        request: DeliveryExecutionRequest,
        send_fn: Callable[
            [], Awaitable[Result[DeliveryTransportOutcome, DeliveryTransportFailure]]
        ],
    ) -> Result[DeliveryReceipt, DomainError]:
        res = await send_fn()
        if res.is_err:
            return Result.fail(res.unwrap_err().error)
        out = res.unwrap()
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id="ig_dlv_ctx",
                idempotency_key=request.idempotency_key,
                target_system=request.target_system,
                transport=request.transport,
                external_ack_id=out.external_ack_id,
                http_status_code=out.http_status_code,
            )
        )


def _build_runtime_context(
    *,
    conns: tuple[ConnectionSpec, ...],
    storage: _FakeStorage,
    publisher: _FakePublisher,
    fixed_now: datetime,
) -> RuntimeContext:
    return RuntimeContext(
        settings=RuntimeSettings.from_env({}),
        db_provider=cast(SessionProviderPort, object()),
        object_storage=cast(ObjectStoragePort, storage),
        claim_check_router=cast(ClaimCheckPort, object()),
        http_client=cast(HttpClientPort, object()),
        soap_client=cast(SoapClientPort, object()),
        connection_repo=cast(ConnectionRepositoryPort, _FakeConnRepo(conns)),
        sync_run_repo=cast(SyncRunRepositoryPort, object()),
        raw_event_repo=cast(RawEventAuditRepositoryPort, object()),
        delivery_ledger_repo=cast(DeliveryLedgerRepositoryPort, object()),
        delivery_executor=cast(DeliveryExecutorPort, _FakeDeliveryExecutor()),
        gem_repo=cast(GlobalEntityMapRepositoryPort, object()),
        message_publisher=cast(JsonMessagePublisherPort, publisher),
        secret_provider=cast(SecretProviderPort, _FakeSecretProvider()),
        clock=lambda: fixed_now,
    )


@pytest.mark.asyncio
async def test_runtime_context_facades_delegate_cleanly() -> None:
    fixed_now = datetime(2026, 11, 1, 9, 30, tzinfo=UTC)
    rest_conn = ConnectionSpec(
        id="ig_con_rest",
        slug="partner-rest",
        name="Partner REST",
        category="PARTNER",
        vendor="vendor_x",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://partner.example.com",
        auth_type=ConnectionAuthType.BEARER_TOKEN,
        secret_ref="partner_bearer",
        status=ConnectionStatus.ACTIVE,
        created_at_utc=fixed_now,
        updated_at_utc=fixed_now,
    )
    storage = _FakeStorage()
    publisher = _FakePublisher()
    ctx = _build_runtime_context(
        conns=(rest_conn,),
        storage=storage,
        publisher=publisher,
        fixed_now=fixed_now,
    )

    conn_res = await ctx.resolve_connection(
        categories="PARTNER",
        protocol=ConnectionProtocol.REST,
        vendor="vendor_x",
    )
    assert conn_res.is_ok
    assert conn_res.unwrap() == rest_conn

    missing_res = await ctx.find_connection(
        categories="PARTNER",
        protocol=ConnectionProtocol.KAFKA,
    )
    assert missing_res.is_ok
    assert missing_res.unwrap() is None

    auth_res = await ctx.resolve_http_auth(rest_conn)
    assert auth_res.is_ok
    assert auth_res.unwrap().headers["Authorization"] == "Bearer token-for-partner_bearer"

    bronze_res = await ctx.archive_bronze(
        stream_name="partner_raw",
        batch_id="ig_bat_1",
        payload_bytes=b'{"ok":true}',
    )
    assert bronze_res.is_ok
    assert storage.last_partition_date == fixed_now

    pub_res = await ctx.publish_kafka_idempotent(
        topic="PARTNER_OUTBOUND",
        key="K-1",
        event_type="platform.event",
        idempotency_key="evt:1",
        target_system="vendor_x",
        entity_type="PARTNER_EVENT",
        entity_id="ig_evt_1",
        contains_pii=False,
        record_count=1,
        payload_bytes=b'[{"id":"1"}]',
    )
    assert pub_res.is_ok
    assert pub_res.unwrap().external_ack_id == "msg-99"
    assert publisher.last_payload == b'[{"id":"1"}]'

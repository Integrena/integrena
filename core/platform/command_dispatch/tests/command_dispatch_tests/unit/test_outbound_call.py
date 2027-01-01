"""Unit tests for Root-1 command_dispatch.outbound audited execution facade."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from command_dispatch import (
    OutboundAuditMetadata,
    execute_audited_outbound_call,
)
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
    ResolvedConnectionAuth,
)
from delivery_ledger import (
    DeliveryClaimOutcome,
    DeliveryClaimResult,
    DeliveryLedgerEntry,
    DeliveryLedgerRepositoryPort,
    DeliveryStatus,
)
from delivery_ledger.ports import ColdBundleAttachmentLike
from seedwork import (
    AuthenticationError,
    DomainError,
    JsonDict,
    NotFoundError,
    Result,
    TransientError,
)
from storage.bronze import BronzeArchiveReceipt

_T0 = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)


class _InMemoryDeliveryLedgerRepo(DeliveryLedgerRepositoryPort):
    def __init__(self) -> None:
        self.delivered_batches: list[DeliveryLedgerEntry] = []
        self.claimed: list[DeliveryLedgerEntry] = []
        self.updated_finals: list[DeliveryLedgerEntry] = []

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        _ = delivery_id
        return None

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
        _ = idempotency_key
        return None

    async def list_by_entity(
        self,
        *,
        entity_type: str,
        entity_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]:
        _ = (entity_type, entity_id, limit)
        return ()

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]:
        _ = now_utc
        self.claimed.append(entry)
        return Result.ok(DeliveryClaimResult(outcome=DeliveryClaimOutcome.CLAIMED_NEW, entry=entry))

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        self.updated_finals.append(entry)
        return Result.ok(entry)

    async def record_delivered_batch(
        self, entries: Sequence[DeliveryLedgerEntry]
    ) -> Result[Mapping[str, str], DomainError]:
        self.delivered_batches.extend(entries)
        return Result.ok({e.idempotency_key: e.id for e in entries})

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[ColdBundleAttachmentLike]
    ) -> Result[int, DomainError]:
        _ = attachments
        return Result.ok(0)


class _FakeOutboundContext:
    def __init__(
        self,
        *,
        conn_result: Result[ConnectionSpec, DomainError] | None = None,
        auth_result: Result[ResolvedConnectionAuth, DomainError] | None = None,
        ledger_repo: _InMemoryDeliveryLedgerRepo | None = None,
    ) -> None:
        default_conn = ConnectionSpec(
            id="ig_con_vendor_1",
            slug="vendor-primary",
            name="Vendor API",
            category="GATEWAY",
            vendor="acme",
            protocol=ConnectionProtocol.REST,
            endpoint_url="https://vendor.example.com",
            auth_type=ConnectionAuthType.NONE,
            status=ConnectionStatus.ACTIVE,
        )
        self._conn_result = conn_result or Result.ok(default_conn)
        self._auth_result = auth_result or Result.ok(
            ResolvedConnectionAuth(headers={"Authorization": "Bearer secret-tok"})
        )
        self._ledger_repo = ledger_repo
        self.bronze_writes: list[tuple[str, str, bytes]] = []

    @property
    def delivery_ledger_repo(self) -> DeliveryLedgerRepositoryPort | None:
        return self._ledger_repo

    def clock(self) -> datetime:
        return _T0

    async def resolve_connection(
        self,
        *,
        categories: str | tuple[str, ...],
        protocol: ConnectionProtocol,
        vendor: str | None = None,
        slug: str | None = None,
        target_label: str = "connection",
    ) -> Result[ConnectionSpec, DomainError]:
        _ = (categories, protocol, vendor, slug, target_label)
        return self._conn_result

    async def resolve_http_auth(
        self, connection: ConnectionSpec
    ) -> Result[ResolvedConnectionAuth, DomainError]:
        _ = connection
        return self._auth_result

    async def archive_bronze(
        self,
        *,
        stream_name: str,
        batch_id: str,
        payload_bytes: bytes,
    ) -> Result[BronzeArchiveReceipt, DomainError]:
        self.bronze_writes.append((stream_name, batch_id, payload_bytes))
        return Result.ok(
            BronzeArchiveReceipt(
                uri=f"s3://bronze/{stream_name}/{batch_id}.json",
                payload_sha256="b" * 64,
                payload_bytes=len(payload_bytes),
            )
        )


@dataclass(frozen=True)
class _VendorResponse:
    ack_id: str
    status_code: int
    raw_bytes: bytes
    response_json: JsonDict


@pytest.mark.unit
@pytest.mark.asyncio
async def test_execute_audited_outbound_call_archives_bronze_records_delivered() -> None:
    ledger = _InMemoryDeliveryLedgerRepo()
    ctx = _FakeOutboundContext(ledger_repo=ledger)
    seen_headers: list[Mapping[str, str]] = []

    async def _call(
        conn: ConnectionSpec, headers: Mapping[str, str]
    ) -> Result[_VendorResponse, DomainError]:
        _ = conn
        seen_headers.append(headers)
        return Result.ok(
            _VendorResponse(
                ack_id="ack-99",
                status_code=202,
                raw_bytes=b'{"ack":"ack-99"}',
                response_json={"ack": "ack-99"},
            )
        )

    res = await execute_audited_outbound_call(
        ctx=ctx,
        categories="GATEWAY",
        protocol=ConnectionProtocol.REST,
        vendor="acme",
        target_label="Acme API",
        idempotency_key="cmd:1:attempt:1",
        entity_type="BULK_COMMAND",
        entity_id="cmd-1",
        trace_id="ig_trc_1",
        correlation_id="corr-1",
        bronze_stream_name="acme_cmds",
        bronze_batch_id="cmd-1-1",
        fallback_request_fn=lambda conn: {"url": conn.endpoint_url},
        call_fn=_call,
        extract_audit_fn=lambda out: OutboundAuditMetadata(
            raw_bytes=out.raw_bytes,
            http_status_code=out.status_code,
            external_ack_id=out.ack_id,
            response_payload_json=out.response_json,
        ),
    )

    assert res.is_ok
    outcome = res.unwrap()
    assert outcome.result.ack_id == "ack-99"
    assert outcome.bronze_uri == "s3://bronze/acme_cmds/cmd-1-1.json"
    assert seen_headers == [{"Authorization": "Bearer secret-tok"}]
    assert len(ctx.bronze_writes) == 1
    assert len(ledger.delivered_batches) == 1
    recorded = ledger.delivered_batches[0]
    assert recorded.status is DeliveryStatus.DELIVERED
    assert recorded.http_status_code == 202
    assert recorded.external_ack_id == "ack-99"
    assert recorded.outbound_payload_uri == "s3://bronze/acme_cmds/cmd-1-1.json"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_execute_audited_outbound_call_records_failure_on_vendor_error() -> None:
    ledger = _InMemoryDeliveryLedgerRepo()
    ctx = _FakeOutboundContext(ledger_repo=ledger)

    async def _fail_call(
        conn: ConnectionSpec, headers: Mapping[str, str]
    ) -> Result[_VendorResponse, DomainError]:
        _ = (conn, headers)
        return Result.fail(
            TransientError(
                code="UPSTREAM_503",
                message="Service unavailable",
                details={"status_code": 503},
            )
        )

    res = await execute_audited_outbound_call(
        ctx=ctx,
        categories="GATEWAY",
        protocol=ConnectionProtocol.REST,
        vendor="acme",
        target_label="Acme API",
        idempotency_key="cmd:2:attempt:1",
        entity_type="BULK_COMMAND",
        entity_id="cmd-2",
        trace_id="ig_trc_2",
        correlation_id="corr-2",
        bronze_stream_name="acme_cmds",
        bronze_batch_id="cmd-2-1",
        fallback_request_fn=lambda conn: {"url": conn.endpoint_url},
        call_fn=_fail_call,
        extract_audit_fn=lambda out: OutboundAuditMetadata(raw_bytes=out.raw_bytes),
    )

    assert res.is_err
    failure = res.unwrap_err()
    assert failure.error.code == "UPSTREAM_503"
    assert failure.connection_id == "ig_con_vendor_1"
    assert not ctx.bronze_writes
    assert len(ledger.updated_finals) == 1
    assert ledger.updated_finals[0].status is DeliveryStatus.FAILED
    assert ledger.updated_finals[0].http_status_code == 503


@pytest.mark.unit
@pytest.mark.asyncio
async def test_execute_audited_outbound_call_fails_fast_when_connection_missing() -> None:
    ctx = _FakeOutboundContext(
        conn_result=Result.fail(NotFoundError(code="NO_CONN", message="No active connection"))
    )
    called = False

    async def _never_called(
        conn: ConnectionSpec, headers: Mapping[str, str]
    ) -> Result[_VendorResponse, DomainError]:
        nonlocal called
        _ = (conn, headers)
        called = True
        return Result.fail(TransientError(code="UNREACHABLE", message="unreachable"))

    res = await execute_audited_outbound_call(
        ctx=ctx,
        categories="GATEWAY",
        protocol=ConnectionProtocol.REST,
        vendor="acme",
        target_label="Acme API",
        idempotency_key="cmd:3:attempt:1",
        entity_type="BULK_COMMAND",
        entity_id="cmd-3",
        trace_id=None,
        correlation_id=None,
        bronze_stream_name="acme_cmds",
        bronze_batch_id="cmd-3-1",
        fallback_request_fn=lambda conn: {"url": conn.endpoint_url},
        call_fn=_never_called,
        extract_audit_fn=lambda out: OutboundAuditMetadata(raw_bytes=out.raw_bytes),
    )

    assert res.is_err
    assert res.unwrap_err().error.code == "NO_CONN"
    assert res.unwrap_err().connection_id is None
    assert called is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_execute_audited_outbound_call_fails_fast_when_auth_fails() -> None:
    ctx = _FakeOutboundContext(
        auth_result=Result.fail(AuthenticationError(code="AUTH_FAILED", message="Bad token"))
    )

    async def _never_called(
        conn: ConnectionSpec, headers: Mapping[str, str]
    ) -> Result[_VendorResponse, DomainError]:
        _ = (conn, headers)
        return Result.fail(TransientError(code="UNREACHABLE", message="unreachable"))

    res = await execute_audited_outbound_call(
        ctx=ctx,
        categories="GATEWAY",
        protocol=ConnectionProtocol.REST,
        vendor="acme",
        target_label="Acme API",
        idempotency_key="cmd:4:attempt:1",
        entity_type="BULK_COMMAND",
        entity_id="cmd-4",
        trace_id=None,
        correlation_id=None,
        bronze_stream_name="acme_cmds",
        bronze_batch_id="cmd-4-1",
        fallback_request_fn=lambda conn: {"url": conn.endpoint_url},
        call_fn=_never_called,
        extract_audit_fn=lambda out: OutboundAuditMetadata(raw_bytes=out.raw_bytes),
    )

    assert res.is_err
    assert res.unwrap_err().error.code == "AUTH_FAILED"
    assert res.unwrap_err().connection_id == "ig_con_vendor_1"

"""Generic audited outbound command call facade (connection + auth + Bronze + DeliveryLedger)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

import structlog

from connections import ConnectionProtocol, ConnectionSpec, ResolvedConnectionAuth
from delivery_ledger import (
    DeliveryLedgerRepositoryPort,
    record_outbound_delivered,
    record_outbound_failed,
)
from security import scrub_string_value
from seedwork import DomainError, JsonDict, Result
from storage.bronze import BronzeArchiveReceipt

logger = structlog.get_logger(__name__)


class OutboundCallContextPort(Protocol):
    """Narrow structural context required by ``execute_audited_outbound_call``."""

    @property
    def delivery_ledger_repo(self) -> DeliveryLedgerRepositoryPort | None: ...

    def clock(self) -> datetime: ...

    async def resolve_connection(
        self,
        *,
        categories: str | tuple[str, ...],
        protocol: ConnectionProtocol,
        vendor: str | None = None,
        slug: str | None = None,
        target_label: str = "connection",
    ) -> Result[ConnectionSpec, DomainError]: ...

    async def resolve_http_auth(
        self, connection: ConnectionSpec
    ) -> Result[ResolvedConnectionAuth, DomainError]: ...

    async def archive_bronze(
        self,
        *,
        stream_name: str,
        batch_id: str,
        payload_bytes: bytes,
    ) -> Result[BronzeArchiveReceipt, DomainError]: ...


@dataclass(frozen=True, slots=True)
class OutboundAuditMetadata:
    """Audit fields extracted from a successful vendor response for Bronze & DeliveryLedger."""

    raw_bytes: bytes
    http_status_code: int = 200
    external_ack_id: str | None = None
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None


@dataclass(frozen=True, slots=True)
class OutboundCallFailure:
    """Structured failure pairing the DomainError with the resolved connection ID (if any)."""

    error: DomainError
    connection_id: str | None = None


@dataclass(frozen=True, slots=True)
class AuditedOutboundOutcome[ResultT]:
    """Completed outbound call paired with resolved connection, Bronze URI, and completion time."""

    result: ResultT
    connection: ConnectionSpec
    bronze_uri: str | None
    completed_at_utc: datetime


async def execute_audited_outbound_call[ResultT](
    *,
    ctx: OutboundCallContextPort,
    categories: str | tuple[str, ...],
    protocol: ConnectionProtocol,
    vendor: str,
    target_label: str,
    idempotency_key: str,
    entity_type: str,
    entity_id: str,
    trace_id: str | None,
    correlation_id: str | None,
    bronze_stream_name: str,
    bronze_batch_id: str,
    fallback_request_fn: Callable[[ConnectionSpec], JsonDict],
    call_fn: Callable[
        [ConnectionSpec, Mapping[str, str]],
        Awaitable[Result[ResultT, DomainError]],
    ],
    extract_audit_fn: Callable[[ResultT], OutboundAuditMetadata],
    contains_pii: bool = False,
) -> Result[AuditedOutboundOutcome[ResultT], OutboundCallFailure]:
    """Resolve connection + auth, execute vendor call, archive Bronze, and audit DeliveryLedger."""
    conn_res = await ctx.resolve_connection(
        categories=categories,
        protocol=protocol,
        vendor=vendor,
        target_label=target_label,
    )
    if conn_res.is_err:
        return Result.fail(OutboundCallFailure(error=conn_res.unwrap_err(), connection_id=None))
    conn = conn_res.unwrap()

    auth_res = await ctx.resolve_http_auth(conn)
    if auth_res.is_err:
        return Result.fail(OutboundCallFailure(error=auth_res.unwrap_err(), connection_id=conn.id))

    fallback_req = fallback_request_fn(conn)
    call_res = await call_fn(conn, auth_res.unwrap().headers)
    if call_res.is_err:
        err = call_res.unwrap_err()
        await record_outbound_failed(
            repo=ctx.delivery_ledger_repo,
            idempotency_key=idempotency_key,
            target_system=vendor,
            entity_type=entity_type,
            entity_id=entity_id,
            trace_id=trace_id,
            correlation_id=correlation_id,
            request_payload_json=fallback_req,
            err=err,
            now_utc=ctx.clock(),
            contains_pii=contains_pii,
        )
        return Result.fail(OutboundCallFailure(error=err, connection_id=conn.id))

    result = call_res.unwrap()
    audit_meta = extract_audit_fn(result)
    bronze_res = await ctx.archive_bronze(
        stream_name=bronze_stream_name,
        batch_id=bronze_batch_id,
        payload_bytes=audit_meta.raw_bytes,
    )
    bronze_uri: str | None = bronze_res.unwrap().uri if bronze_res.is_ok else None
    if bronze_res.is_err:
        bronze_err = bronze_res.unwrap_err()
        logger.error(
            "command_dispatch_bronze_archive_failed",
            stream_name=bronze_stream_name,
            batch_id=bronze_batch_id,
            vendor=vendor,
            error_code=bronze_err.code,
            message=scrub_string_value(bronze_err.message),
        )

    after_utc = ctx.clock()
    await record_outbound_delivered(
        repo=ctx.delivery_ledger_repo,
        idempotency_key=idempotency_key,
        target_system=vendor,
        entity_type=entity_type,
        entity_id=entity_id,
        trace_id=trace_id,
        correlation_id=correlation_id,
        http_status_code=audit_meta.http_status_code,
        external_ack_id=audit_meta.external_ack_id,
        request_payload_json=audit_meta.request_payload_json or fallback_req,
        response_payload_json=audit_meta.response_payload_json,
        outbound_payload_uri=bronze_uri,
        now_utc=after_utc,
        contains_pii=contains_pii,
    )
    return Result.ok(
        AuditedOutboundOutcome(
            result=result,
            connection=conn,
            bronze_uri=bronze_uri,
            completed_at_utc=after_utc,
        )
    )


__all__ = [
    "AuditedOutboundOutcome",
    "OutboundAuditMetadata",
    "OutboundCallContextPort",
    "OutboundCallFailure",
    "execute_audited_outbound_call",
]

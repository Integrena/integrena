"""Bulk PostgreSQL 16 write helpers for STREAM_DIRECT delivery receipts and cold-ref backfill."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from sqlalchemy import BigInteger, Integer, Text, bindparam, select, text
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DatabaseError
from database.interceptors import intercept_db_errors
from delivery_ledger.domain import DeliveryLedgerEntry, DeliveryStatus
from delivery_ledger.models import DeliveryLedgerRecord
from delivery_ledger.ports import ColdBundleAttachmentLike
from seedwork import DomainError, Result, ValidationError

_CHUNK_SIZE = 1000


async def record_delivered_batch_in_session(
    session: AsyncSession,
    entries: Sequence[DeliveryLedgerEntry],
) -> Result[Mapping[str, str], DomainError]:
    """Idempotently bulk-insert DELIVERED receipts and return {idempotency_key: id}."""
    if not entries:
        return Result.ok({})
    for entry in entries:
        if entry.status is not DeliveryStatus.DELIVERED:
            return Result.fail(
                ValidationError(
                    code="INVALID_DIRECT_DELIVERY_STATUS",
                    message=(
                        f"record_delivered_batch requires DeliveryStatus.DELIVERED "
                        f"(got {entry.status.value} for '{entry.idempotency_key}')."
                    ),
                )
            )
    rows = [
        {
            "id": e.id,
            "idempotency_key": e.idempotency_key,
            "target_system": e.target_system,
            "transport": e.transport.value,
            "entity_type": e.entity_type,
            "entity_id": e.entity_id,
            "contains_pii": e.contains_pii,
            "trace_id": e.trace_id,
            "correlation_id": e.correlation_id,
            "status": e.status.value,
            "attempt_count": e.attempt_count,
            "lease_expires_at_utc": None,
            "http_status_code": e.http_status_code,
            "external_ack_id": e.external_ack_id,
            "payload_sha256": e.payload_sha256,
            "request_payload_json": (
                dict(e.request_payload_json) if e.request_payload_json is not None else None
            ),
            "response_payload_json": (
                dict(e.response_payload_json) if e.response_payload_json is not None else None
            ),
            "outbound_payload_uri": e.outbound_payload_uri,
            "outbound_byte_offset": e.outbound_byte_offset,
            "outbound_byte_length": e.outbound_byte_length,
            "outbound_codec": e.outbound_codec,
            "outbound_frame_sha256": e.outbound_frame_sha256,
            "payload_hot_ref": e.payload_hot_ref,
            "error_code": e.error_code,
            "error_detail": e.error_detail,
            "record_count": e.record_count,
            "created_at_utc": e.created_at_utc,
            "updated_at_utc": e.updated_at_utc,
            "delivered_at_utc": e.delivered_at_utc,
        }
        for e in entries
    ]
    resolved: dict[str, str] = {}
    try:
        async with session.begin_nested(), intercept_db_errors():
            for idx in range(0, len(rows), _CHUNK_SIZE):
                chunk = rows[idx : idx + _CHUNK_SIZE]
                stmt = (
                    pg_insert(DeliveryLedgerRecord)
                    .values(chunk)
                    .on_conflict_do_nothing(index_elements=[DeliveryLedgerRecord.idempotency_key])
                    .returning(DeliveryLedgerRecord.idempotency_key, DeliveryLedgerRecord.id)
                )
                for idem_key, row_id in (await session.execute(stmt)).all():
                    resolved[idem_key] = row_id
                missing_keys = [
                    str(r["idempotency_key"])
                    for r in chunk
                    if str(r["idempotency_key"]) not in resolved
                ]
                if missing_keys:
                    existing_stmt = select(
                        DeliveryLedgerRecord.idempotency_key, DeliveryLedgerRecord.id
                    ).where(DeliveryLedgerRecord.idempotency_key.in_(missing_keys))
                    for idem_key, row_id in (await session.execute(existing_stmt)).all():
                        resolved[idem_key] = row_id
    except DatabaseError as exc:
        return Result.fail(
            ValidationError(
                code="DELIVERY_LEDGER_BATCH_INSERT_FAILED",
                message=f"Failed to bulk-insert {len(entries)} delivery_ledger rows: {exc}",
            )
        )
    return Result.ok(resolved)


async def attach_delivery_cold_bundle_refs_batch_in_session(
    session: AsyncSession,
    attachments: Sequence[ColdBundleAttachmentLike],
) -> Result[int, DomainError]:
    """Bulk-attach compacted RustFS ``.igb`` byte-range refs onto pending ``delivery_ledger`` rows."""
    if not attachments:
        return Result.ok(0)
    stmt = text(
        "UPDATE delivery_ledger AS d "
        "SET outbound_payload_uri = v.bundle_uri, "
        "    outbound_byte_offset = v.byte_offset, "
        "    outbound_byte_length = v.byte_length, "
        "    outbound_codec = v.codec, "
        "    outbound_frame_sha256 = v.frame_sha "
        "FROM unnest(:hot_refs, :uris, :offsets, :lengths, :codecs, :shas) "
        "  AS v(hot_ref, bundle_uri, byte_offset, byte_length, codec, frame_sha) "
        "WHERE d.payload_hot_ref = v.hot_ref "
        "  AND d.outbound_payload_uri IS NULL "
        "RETURNING d.id"
    ).bindparams(
        bindparam("hot_refs", type_=ARRAY(Text)),
        bindparam("uris", type_=ARRAY(Text)),
        bindparam("offsets", type_=ARRAY(BigInteger)),
        bindparam("lengths", type_=ARRAY(Integer)),
        bindparam("codecs", type_=ARRAY(Text)),
        bindparam("shas", type_=ARRAY(Text)),
    )
    total = 0
    try:
        async with session.begin_nested(), intercept_db_errors():
            for idx in range(0, len(attachments), _CHUNK_SIZE):
                chunk = attachments[idx : idx + _CHUNK_SIZE]
                res = await session.execute(
                    stmt,
                    {
                        "hot_refs": [a.payload_hot_ref for a in chunk],
                        "uris": [a.cold_ref.bundle_uri for a in chunk],
                        "offsets": [a.cold_ref.byte_offset for a in chunk],
                        "lengths": [a.cold_ref.byte_length for a in chunk],
                        "codecs": [a.cold_ref.codec.value for a in chunk],
                        "shas": [a.cold_ref.frame_sha256 for a in chunk],
                    },
                )
                total += len(res.scalars().all())
    except DatabaseError as exc:
        return Result.fail(
            ValidationError(
                code="DELIVERY_COLD_REF_BACKFILL_FAILED",
                message=f"Failed to attach cold bundle refs on delivery_ledger: {exc}",
            )
        )
    return Result.ok(total)


__all__ = [
    "attach_delivery_cold_bundle_refs_batch_in_session",
    "record_delivered_batch_in_session",
]

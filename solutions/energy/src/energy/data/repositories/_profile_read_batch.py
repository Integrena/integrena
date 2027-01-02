"""Zero-N+1 bulk PostgreSQL 16 query and update helpers for Kafka DIRECT_INGEST profile callbacks."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from sqlalchemy import Integer, Text, bindparam, func, select, text, tuple_
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.ext.asyncio import AsyncSession

from energy.data.repositories._profile_read_claim import finalize_profile_read_batch_in_session
from energy.data.repositories._profile_read_mapper import (
    profile_read_batch_to_domain,
    profile_read_command_to_domain,
)
from energy.data.tables import ProfileReadBatchRecord, ProfileReadCommandRecord
from energy.domain.models import (
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandTerminalUpdate,
)
from seedwork import DomainError, OpsPage, Result, chunk_sequence

_CHUNK_SIZE = 1000


async def get_commands_and_batches_by_hes_job_ids_in_session(
    session: AsyncSession,
    keys: Sequence[tuple[str, str]],
) -> tuple[Mapping[tuple[str, str], ProfileReadCommand], Mapping[str, ProfileReadBatch]]:
    """Load all commands & parent batches for a micro-batch of (hes_vendor, hes_job_id) pairs."""
    normalized = sorted(
        {(v.strip().lower(), j.strip()) for v, j in keys if v.strip() and j.strip()}
    )
    if not normalized:
        return ({}, {})

    commands_by_key: dict[tuple[str, str], ProfileReadCommand] = {}
    batch_ids: set[str] = set()
    for slice_keys in chunk_sequence(normalized, size=_CHUNK_SIZE):
        stmt = select(ProfileReadCommandRecord).where(
            tuple_(ProfileReadCommandRecord.hes_vendor, ProfileReadCommandRecord.hes_job_id).in_(
                slice_keys
            )
        )
        for row in (await session.execute(stmt)).scalars().all():
            cmd = profile_read_command_to_domain(row)
            if cmd.hes_vendor and cmd.hes_job_id:
                commands_by_key[(cmd.hes_vendor.lower(), cmd.hes_job_id)] = cmd
                batch_ids.add(cmd.batch_id)

    batches_by_id: dict[str, ProfileReadBatch] = {}
    for slice_bids in chunk_sequence(sorted(batch_ids), size=_CHUNK_SIZE):
        b_stmt = select(ProfileReadBatchRecord).where(ProfileReadBatchRecord.id.in_(slice_bids))
        for b_row in (await session.execute(b_stmt)).scalars().all():
            batches_by_id[b_row.id] = profile_read_batch_to_domain(b_row)

    return (commands_by_key, batches_by_id)


async def mark_commands_terminal_batch_in_session(
    session: AsyncSession,
    *,
    updates: Sequence[ProfileReadCommandTerminalUpdate],
    now_utc: datetime,
) -> Result[int, DomainError]:
    """Bulk-mark profile_read_commands terminal in one SQL unnest statement (zero N+1)."""
    if not updates:
        return Result.ok(0)

    stmt = text(
        "UPDATE profile_read_commands AS c "
        "SET status = v.status, "
        "    attempts_used = v.attempts_used, "
        "    next_attempt_at_utc = NULL, "
        "    dispatch_lease_expires_at_utc = NULL, "
        "    records_published = v.records_published, "
        "    delivery_ledger_id = COALESCE(NULLIF(v.dlv_id, ''), c.delivery_ledger_id), "
        "    status_delivery_ledger_id = COALESCE(NULLIF(v.status_dlv_id, ''), c.status_delivery_ledger_id), "
        "    bronze_uri = COALESCE(NULLIF(v.bronze_uri, ''), c.bronze_uri), "
        "    hes_vendor = COALESCE(NULLIF(v.hes_vendor, ''), c.hes_vendor), "
        "    hes_connection_id = COALESCE(NULLIF(v.hes_conn_id, ''), c.hes_connection_id), "
        "    error_code = NULLIF(v.error_code, ''), "
        "    error_message = NULLIF(v.error_message, ''), "
        "    completed_at_utc = :now_utc, "
        "    updated_at_utc = :now_utc "
        "FROM unnest("
        "    :cmd_ids, :statuses, :attempts, :rec_counts, :dlv_ids, :status_dlv_ids, "
        "    :bronze_uris, :hes_vendors, :hes_conn_ids, :err_codes, :err_msgs"
        ") AS v("
        "    cmd_id, status, attempts_used, records_published, dlv_id, status_dlv_id, "
        "    bronze_uri, hes_vendor, hes_conn_id, error_code, error_message"
        ") "
        "WHERE c.id = v.cmd_id "
        "RETURNING c.id"
    ).bindparams(
        bindparam("cmd_ids", type_=ARRAY(Text)),
        bindparam("statuses", type_=ARRAY(Text)),
        bindparam("attempts", type_=ARRAY(Integer)),
        bindparam("rec_counts", type_=ARRAY(Integer)),
        bindparam("dlv_ids", type_=ARRAY(Text)),
        bindparam("status_dlv_ids", type_=ARRAY(Text)),
        bindparam("bronze_uris", type_=ARRAY(Text)),
        bindparam("hes_vendors", type_=ARRAY(Text)),
        bindparam("hes_conn_ids", type_=ARRAY(Text)),
        bindparam("err_codes", type_=ARRAY(Text)),
        bindparam("err_msgs", type_=ARRAY(Text)),
    )

    updated = 0
    for chunk in chunk_sequence(list(updates), size=_CHUNK_SIZE):
        res = await session.execute(
            stmt,
            {
                "now_utc": now_utc,
                "cmd_ids": [u.command_id for u in chunk],
                "statuses": [u.status.value for u in chunk],
                "attempts": [u.attempts_used for u in chunk],
                "rec_counts": [u.records_published for u in chunk],
                "dlv_ids": [u.delivery_ledger_id or "" for u in chunk],
                "status_dlv_ids": [u.status_delivery_ledger_id or "" for u in chunk],
                "bronze_uris": [u.bronze_uri or "" for u in chunk],
                "hes_vendors": [u.hes_vendor or "" for u in chunk],
                "hes_conn_ids": [u.hes_connection_id or "" for u in chunk],
                "err_codes": [u.error_code or "" for u in chunk],
                "err_msgs": [(u.error_message[:1000] if u.error_message else "") for u in chunk],
            },
        )
        updated += len(res.scalars().all())
    await session.flush()
    return Result.ok(updated)


async def finalize_batches_bulk_in_session(
    session: AsyncSession,
    *,
    batch_ids: Sequence[str],
    now_utc: datetime,
) -> Result[int, DomainError]:
    """Finalize all distinct touched profile_read_batches cleanly within one DB transaction."""
    unique_ids = sorted({bid.strip() for bid in batch_ids if bid.strip()})
    if not unique_ids:
        return Result.ok(0)
    finalized = 0
    for bid in unique_ids:
        res = await finalize_profile_read_batch_in_session(session, batch_id=bid, now_utc=now_utc)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        finalized += 1
    return Result.ok(finalized)


async def list_profile_read_batches_in_session(
    session: AsyncSession,
    *,
    status: ProfileReadBatchStatus | None = None,
    limit: int = 50,
    offset: int = 0,
) -> OpsPage[ProfileReadBatch]:
    """Return a paginated, newest-first page of profile_read_batches."""
    count_stmt = select(func.count()).select_from(ProfileReadBatchRecord)
    rows_stmt = (
        select(ProfileReadBatchRecord)
        .order_by(ProfileReadBatchRecord.created_at_utc.desc(), ProfileReadBatchRecord.id.desc())
        .limit(max(1, min(limit, 200)))
        .offset(max(0, offset))
    )
    if status is not None:
        count_stmt = count_stmt.where(ProfileReadBatchRecord.status == status.value)
        rows_stmt = rows_stmt.where(ProfileReadBatchRecord.status == status.value)
    total = int((await session.execute(count_stmt)).scalar_one())
    rows = (await session.execute(rows_stmt)).scalars().all()
    return OpsPage(
        items=tuple(profile_read_batch_to_domain(row) for row in rows),
        total_count=total,
    )


__all__ = [
    "finalize_batches_bulk_in_session",
    "get_commands_and_batches_by_hes_job_ids_in_session",
    "list_profile_read_batches_in_session",
    "mark_commands_terminal_batch_in_session",
]

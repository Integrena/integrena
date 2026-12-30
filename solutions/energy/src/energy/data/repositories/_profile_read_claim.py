"""Keyset due-chunk claiming, stale-lease reclaim, and hard-expiry SQL helper for Profile Reads."""

from __future__ import annotations

from datetime import datetime, timedelta

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from energy.data.repositories._profile_read_mapper import (
    profile_read_batch_to_domain,
    profile_read_command_to_domain,
)
from energy.data.tables import ProfileReadBatchRecord, ProfileReadCommandRecord
from energy.domain.models import (
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadDueChunk,
    ProfileReadErrorCode,
    ProfileReadValidationErrorCode,
)
from energy.domain.rules import compute_batch_terminal_status
from seedwork import DomainError, NotFoundError, Result

_NON_TERMINAL_CMD_STATUSES = (
    ProfileReadCommandStatus.PENDING.value,
    ProfileReadCommandStatus.DISPATCHING.value,
    ProfileReadCommandStatus.RETRY_SCHEDULED.value,
)
_EXPIRABLE_CMD_STATUSES = (
    ProfileReadCommandStatus.PENDING.value,
    ProfileReadCommandStatus.RETRY_SCHEDULED.value,
)


async def claim_due_profile_read_chunk(
    session: AsyncSession,
    *,
    batch_id: str,
    now_utc: datetime,
    lease_seconds: int,
    limit: int = 250,
) -> ProfileReadDueChunk:
    """Reclaim stale leases, mark expired commands, and keyset-claim up to ``limit`` due rows."""
    batch_row = (
        await session.execute(
            select(ProfileReadBatchRecord).where(ProfileReadBatchRecord.id == batch_id)
        )
    ).scalar_one_or_none()
    if batch_row is None:
        return ProfileReadDueChunk((), (), None, False)

    # 1. Reclaim stale DISPATCHING leases from crashed workers
    await session.execute(
        update(ProfileReadCommandRecord)
        .where(
            ProfileReadCommandRecord.batch_id == batch_id,
            ProfileReadCommandRecord.status == ProfileReadCommandStatus.DISPATCHING.value,
            ProfileReadCommandRecord.dispatch_lease_expires_at_utc <= now_utc,
        )
        .values(
            status=ProfileReadCommandStatus.RETRY_SCHEDULED.value,
            next_attempt_at_utc=now_utc,
            dispatch_lease_expires_at_utc=None,
            updated_at_utc=now_utc,
        )
    )

    # 2. Mark expired commands once batch hard deadline elapsed
    expired_ids: tuple[str, ...] = ()
    if batch_row.expiry_at_utc is not None and now_utc >= batch_row.expiry_at_utc:
        exp_rows = (
            (
                await session.execute(
                    select(ProfileReadCommandRecord.id)
                    .where(
                        ProfileReadCommandRecord.batch_id == batch_id,
                        ProfileReadCommandRecord.status.in_(_EXPIRABLE_CMD_STATUSES),
                    )
                    .order_by(ProfileReadCommandRecord.id.asc())
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
            )
            .scalars()
            .all()
        )
        expired_ids = tuple(str(cid) for cid in exp_rows)
        if expired_ids:
            await session.execute(
                update(ProfileReadCommandRecord)
                .where(ProfileReadCommandRecord.id.in_(expired_ids))
                .values(
                    status=ProfileReadCommandStatus.EXPIRED.value,
                    next_attempt_at_utc=None,
                    dispatch_lease_expires_at_utc=None,
                    error_code=func.coalesce(
                        ProfileReadCommandRecord.error_code,
                        ProfileReadErrorCode.COMMAND_EXPIRED.value,
                    ),
                    completed_at_utc=now_utc,
                    updated_at_utc=now_utc,
                )
            )

    # 3. Keyset-claim due PENDING / RETRY_SCHEDULED commands
    claimed: list[ProfileReadCommand] = []
    if batch_row.expiry_at_utc is None or now_utc < batch_row.expiry_at_utc:
        due_rows = (
            (
                await session.execute(
                    select(ProfileReadCommandRecord)
                    .where(
                        ProfileReadCommandRecord.batch_id == batch_id,
                        ProfileReadCommandRecord.status.in_(_EXPIRABLE_CMD_STATUSES),
                        ProfileReadCommandRecord.next_attempt_at_utc.is_not(None),
                        ProfileReadCommandRecord.next_attempt_at_utc <= now_utc,
                    )
                    .order_by(
                        ProfileReadCommandRecord.next_attempt_at_utc.asc(),
                        ProfileReadCommandRecord.id.asc(),
                    )
                    .limit(limit)
                    .with_for_update(skip_locked=True)
                )
            )
            .scalars()
            .all()
        )
        lease_until = now_utc + timedelta(seconds=max(5, lease_seconds))
        for row in due_rows:
            row.status = ProfileReadCommandStatus.DISPATCHING.value
            row.next_attempt_at_utc = None
            row.dispatch_lease_expires_at_utc = lease_until
            if row.execution_started_at_utc is None:
                row.execution_started_at_utc = now_utc
            row.updated_at_utc = now_utc
            claimed.append(profile_read_command_to_domain(row))
        if claimed and batch_row.status == ProfileReadBatchStatus.RECEIVED.value:
            batch_row.status = ProfileReadBatchStatus.PROCESSING.value

    await session.flush()

    unfinished_count = int(
        (
            await session.execute(
                select(func.count())
                .select_from(ProfileReadCommandRecord)
                .where(
                    ProfileReadCommandRecord.batch_id == batch_id,
                    ProfileReadCommandRecord.status.in_(_NON_TERMINAL_CMD_STATUSES),
                )
            )
        ).scalar_one()
    )
    next_due = (
        await session.execute(
            select(func.min(ProfileReadCommandRecord.next_attempt_at_utc)).where(
                ProfileReadCommandRecord.batch_id == batch_id,
                ProfileReadCommandRecord.next_attempt_at_utc.is_not(None),
            )
        )
    ).scalar_one_or_none()
    next_lease = (
        await session.execute(
            select(func.min(ProfileReadCommandRecord.dispatch_lease_expires_at_utc)).where(
                ProfileReadCommandRecord.batch_id == batch_id,
                ProfileReadCommandRecord.status == ProfileReadCommandStatus.DISPATCHING.value,
            )
        )
    ).scalar_one_or_none()
    wake_candidates = [
        ts
        for ts in (next_due, next_lease, batch_row.expiry_at_utc)
        if ts is not None and ts > now_utc
    ]
    return ProfileReadDueChunk(
        expired_command_ids=expired_ids,
        claimed_commands=tuple(claimed),
        next_wake_utc=min(wake_candidates) if wake_candidates else None,
        has_unfinished_commands=unfinished_count > 0,
    )


async def finalize_profile_read_batch_in_session(
    session: AsyncSession,
    *,
    batch_id: str,
    now_utc: datetime,
) -> Result[ProfileReadBatch, DomainError]:
    """Update live batch counters; hold at AWAITING_HES_DATA until async callbacks finish."""
    batch_row = (
        await session.execute(
            select(ProfileReadBatchRecord)
            .where(ProfileReadBatchRecord.id == batch_id)
            .with_for_update()
        )
    ).scalar_one_or_none()
    if batch_row is None:
        return Result.fail(
            NotFoundError(
                code=ProfileReadValidationErrorCode.PROFILE_READ_BATCH_NOT_FOUND.value,
                message=f"Profile read batch '{batch_id}' was not found.",
                remediation_hint="Verify batch_id from GET /api/v1/profile-reads before finalizing.",
            )
        )

    counts_rows = (
        await session.execute(
            select(ProfileReadCommandRecord.status, func.count())
            .where(ProfileReadCommandRecord.batch_id == batch_id)
            .group_by(ProfileReadCommandRecord.status)
        )
    ).all()
    counts = {str(status): int(cnt) for status, cnt in counts_rows}
    batch_row.succeeded_count = counts.get(ProfileReadCommandStatus.SUCCESS.value, 0)
    batch_row.partial_count = counts.get(ProfileReadCommandStatus.PARTIAL_SUCCESS.value, 0)
    batch_row.no_data_count = counts.get(ProfileReadCommandStatus.NO_DATA.value, 0)
    batch_row.failed_count = counts.get(ProfileReadCommandStatus.FAILED.value, 0)
    batch_row.expired_count = counts.get(ProfileReadCommandStatus.EXPIRED.value, 0)

    awaiting_count = counts.get(ProfileReadCommandStatus.AWAITING_HES_DATA.value, 0)
    in_flight_count = sum(counts.get(st, 0) for st in _NON_TERMINAL_CMD_STATUSES)
    if awaiting_count > 0 or in_flight_count > 0:
        batch_row.status = (
            ProfileReadBatchStatus.AWAITING_HES_DATA.value
            if awaiting_count > 0
            else ProfileReadBatchStatus.PROCESSING.value
        )
        batch_row.completed_at_utc = None
    else:
        batch_row.status = compute_batch_terminal_status(
            total_devices=batch_row.total_devices,
            succeeded_count=batch_row.succeeded_count,
            partial_count=batch_row.partial_count,
            no_data_count=batch_row.no_data_count,
            failed_count=batch_row.failed_count,
            expired_count=batch_row.expired_count,
        ).value
        batch_row.completed_at_utc = now_utc
    await session.flush()
    return Result.ok(profile_read_batch_to_domain(batch_row))


async def list_overdue_awaiting_commands_in_session(
    session: AsyncSession,
    *,
    now_utc: datetime,
    limit: int = 250,
) -> tuple[ProfileReadCommand, ...]:
    """Return bounded AWAITING_HES_DATA commands whose batch expiryTimestamp has elapsed."""
    capped = max(1, min(limit, 1000))
    stmt = (
        select(ProfileReadCommandRecord)
        .join(
            ProfileReadBatchRecord,
            ProfileReadBatchRecord.id == ProfileReadCommandRecord.batch_id,
        )
        .where(
            ProfileReadCommandRecord.status == ProfileReadCommandStatus.AWAITING_HES_DATA.value,
            ProfileReadBatchRecord.expiry_at_utc.is_not(None),
            ProfileReadBatchRecord.expiry_at_utc <= now_utc,
        )
        .order_by(ProfileReadBatchRecord.expiry_at_utc.asc(), ProfileReadCommandRecord.id.asc())
        .limit(capped)
    )
    rows = (await session.execute(stmt)).scalars().all()
    return tuple(profile_read_command_to_domain(row) for row in rows)


__all__ = [
    "claim_due_profile_read_chunk",
    "finalize_profile_read_batch_in_session",
    "list_overdue_awaiting_commands_in_session",
]

"""Keyset due-chunk claiming, stale-lease reclaim, and hard-expiry SQL helper for Profile Reads."""

from __future__ import annotations

from datetime import datetime, timedelta

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from energy.data.repositories._profile_read_mapper import profile_read_command_to_domain
from energy.data.tables import ProfileReadBatchRecord, ProfileReadCommandRecord
from energy.domain.models import (
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadDueChunk,
    ProfileReadErrorCode,
)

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


__all__ = ["claim_due_profile_read_chunk"]

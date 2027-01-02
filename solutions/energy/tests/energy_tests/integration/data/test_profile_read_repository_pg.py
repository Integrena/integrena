"""SRP PostgreSQL 16 nested-SAVEPOINT integration tests for ProfileReadRepository & Data Explorer."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import cast

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort
from energy.data.repositories import SqlAlchemyProfileReadRepository
from energy.domain.entity_specs_profile import (
    PROFILE_READ_BATCHES_SPEC,
    PROFILE_READ_COMMANDS_SPEC,
)
from energy.domain.models import (
    EnergyIdPrefix,
    ProfileCommandDestination,
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadName,
    ProfileReadPriority,
    ProfileReadValidationErrorCode,
)
from http_api import SqlAlchemyGenericEntityStore
from seedwork import generate_id

pytestmark = pytest.mark.narrow_integration

_T0 = datetime(2026, 10, 15, 6, 0, 0, tzinfo=UTC)


class _SessionWrapper:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @asynccontextmanager
    async def read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        yield self._session


def _build_batch(
    *,
    request_id: str,
    fingerprint: str = "a" * 64,
    expiry_at_utc: datetime | None = None,
    device_count: int = 2,
) -> tuple[ProfileReadBatch, tuple[ProfileReadCommand, ...]]:
    batch_id = generate_id(EnergyIdPrefix.PROFILE_READ_BATCH)
    batch = ProfileReadBatch(
        id=batch_id,
        source_system="ORACLE_MDMS",
        request_id=request_id,
        request_fingerprint_sha256=fingerprint,
        key_reference="REF-PG-1",
        profile_name=ProfileReadName.DAILY_LOAD_PROFILE,
        profile_obis="1.0.99.2.0.255",
        command_to=ProfileCommandDestination.HESDB,
        priority=ProfileReadPriority.NORMAL,
        start_date_utc=_T0 - timedelta(days=1),
        end_date_utc=_T0,
        expiry_at_utc=expiry_at_utc,
        retry_count_limit=2,
        retry_interval_seconds=900,
        total_devices=device_count,
        succeeded_count=0,
        partial_count=0,
        no_data_count=0,
        failed_count=0,
        expired_count=0,
        status=ProfileReadBatchStatus.RECEIVED,
        temporal_workflow_id=f"profile-read:{batch_id}",
        raw_event_id=None,
        ack_timestamp_utc=_T0,
        created_at_utc=_T0,
    )
    commands = tuple(
        ProfileReadCommand(
            id=generate_id(EnergyIdPrefix.PROFILE_READ_COMMAND),
            batch_id=batch_id,
            device_id=f"MTR-PG-{i}",
            tracking_id=f"TRK-{request_id}-{i}",
            status=ProfileReadCommandStatus.PENDING,
            attempts_used=0,
            next_attempt_at_utc=_T0,
            dispatch_lease_expires_at_utc=None,
            hes_vendor=None,
            hes_connection_id=None,
            bronze_uri=None,
            delivery_ledger_id=None,
            status_delivery_ledger_id=None,
            records_published=0,
            error_code=None,
            error_message=None,
            execution_started_at_utc=None,
            completed_at_utc=None,
            updated_at_utc=_T0,
        )
        for i in range(device_count)
    )
    return batch, commands


@pytest.mark.asyncio
async def test_profile_read_repo_idempotent_replay_conflict_pg(db_session: AsyncSession) -> None:
    repo = SqlAlchemyProfileReadRepository(db_session)
    batch, cmds = _build_batch(request_id="REQ-PG-IDEMP")
    created = (await repo.create_batch_idempotent(batch=batch, commands=cmds)).unwrap()
    assert not created.is_replay

    replay = (await repo.create_batch_idempotent(batch=batch, commands=cmds)).unwrap()
    assert replay.is_replay
    assert replay.batch.id == batch.id

    conflicting_batch, conflicting_cmds = _build_batch(
        request_id="REQ-PG-IDEMP", fingerprint="b" * 64
    )
    conflict_res = await repo.create_batch_idempotent(
        batch=conflicting_batch, commands=conflicting_cmds
    )
    assert conflict_res.is_err
    assert (
        conflict_res.unwrap_err().code
        == ProfileReadValidationErrorCode.DUPLICATE_REQUEST_ID_CONFLICT.value
    )


@pytest.mark.asyncio
async def test_profile_read_repo_claims_due_reclaims_stale_lease_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyProfileReadRepository(db_session)
    batch, cmds = _build_batch(request_id="REQ-PG-LEASE", device_count=2)
    _ = (await repo.create_batch_idempotent(batch=batch, commands=cmds)).unwrap()

    first = await repo.claim_due_chunk(batch_id=batch.id, now_utc=_T0, lease_seconds=60, limit=1)
    assert len(first.claimed_commands) == 1
    assert first.has_unfinished_commands

    reclaimed = await repo.claim_due_chunk(
        batch_id=batch.id,
        now_utc=_T0 + timedelta(seconds=120),
        lease_seconds=60,
        limit=10,
    )
    assert len(reclaimed.claimed_commands) == 2


@pytest.mark.asyncio
async def test_profile_read_repo_marks_expired_on_deadline_finalizes_counters_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyProfileReadRepository(db_session)
    expiry = _T0 + timedelta(minutes=30)
    batch, cmds = _build_batch(request_id="REQ-PG-EXP", expiry_at_utc=expiry, device_count=2)
    _ = (await repo.create_batch_idempotent(batch=batch, commands=cmds)).unwrap()

    _ = (
        await repo.mark_command_terminal(
            command_id=cmds[0].id,
            status=ProfileReadCommandStatus.SUCCESS,
            attempts_used=1,
            records_published=4,
            delivery_ledger_id=None,
            status_delivery_ledger_id=None,
            bronze_uri="s3://bronze/profile_read/zonos/a1.json.gz",
            hes_vendor="zonos",
            hes_connection_id=None,
            error_code=None,
            error_message=None,
            now_utc=_T0 + timedelta(minutes=5),
        )
    ).unwrap()

    exp_chunk = await repo.claim_due_chunk(
        batch_id=batch.id, now_utc=expiry + timedelta(seconds=1), lease_seconds=60, limit=10
    )
    assert exp_chunk.expired_command_ids == (cmds[1].id,)
    assert not exp_chunk.has_unfinished_commands

    final = (
        await repo.finalize_batch(batch_id=batch.id, now_utc=expiry + timedelta(seconds=2))
    ).unwrap()
    assert final.status is ProfileReadBatchStatus.PARTIAL
    assert final.succeeded_count == 1
    assert final.expired_count == 1
    expired_cmd = (await repo.get_commands_by_ids((cmds[1].id,)))[0]
    assert expired_cmd.error_code == ProfileReadErrorCode.COMMAND_EXPIRED.value


@pytest.mark.asyncio
async def test_profile_read_commands_explorer_lists_rows_pg(db_session: AsyncSession) -> None:
    repo = SqlAlchemyProfileReadRepository(db_session)
    batch, cmds = _build_batch(request_id="REQ-PG-EXP-UI", device_count=1)
    _ = (await repo.create_batch_idempotent(batch=batch, commands=cmds)).unwrap()

    store = SqlAlchemyGenericEntityStore(
        db_provider=cast(SessionProviderPort, _SessionWrapper(db_session))
    )
    batch_page = await store.list_rows(
        PROFILE_READ_BATCHES_SPEC,
        query="REQ-PG-EXP-UI",
        connection_id=None,
        status=None,
        extra_filters={"profile_name": ProfileReadName.DAILY_LOAD_PROFILE.value},
        limit=10,
        offset=0,
    )
    assert batch_page.total_count == 1
    assert batch_page.items[0]["request_id"] == "REQ-PG-EXP-UI"

    page = await store.list_rows(
        PROFILE_READ_COMMANDS_SPEC,
        query="TRK-REQ-PG-EXP-UI",
        connection_id=None,
        status=None,
        extra_filters={"batch_id": batch.id},
        limit=10,
        offset=0,
    )
    assert page.total_count == 1
    assert page.items[0]["tracking_id"] == "TRK-REQ-PG-EXP-UI-0"


@pytest.mark.asyncio
async def test_profile_read_repo_holds_awaiting_hes_data_until_callback_finalizes_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyProfileReadRepository(db_session)
    batch, cmds = _build_batch(
        request_id="REQ-PG-ASYNC",
        expiry_at_utc=_T0 + timedelta(seconds=5),
        device_count=1,
    )
    _ = (await repo.create_batch_idempotent(batch=batch, commands=cmds)).unwrap()

    _ = (
        await repo.mark_command_awaiting_hes_data(
            command_id=cmds[0].id,
            attempts_used=1,
            hes_vendor="zonos",
            hes_connection_id=None,
            hes_job_id="hes-job-pg-42",
            bronze_uri="s3://bronze/ack.json",
            now_utc=_T0 + timedelta(seconds=2),
        )
    ).unwrap()

    found = await repo.get_command_by_hes_job_id(hes_vendor="zonos", hes_job_id="hes-job-pg-42")
    assert found is not None
    assert found.id == cmds[0].id
    assert found.status is ProfileReadCommandStatus.AWAITING_HES_DATA

    assert not await repo.list_overdue_awaiting_commands(now_utc=_T0 + timedelta(seconds=3))
    overdue = await repo.list_overdue_awaiting_commands(now_utc=_T0 + timedelta(seconds=6))
    assert [c.id for c in overdue] == [cmds[0].id]

    held = (
        await repo.finalize_batch(batch_id=batch.id, now_utc=_T0 + timedelta(seconds=3))
    ).unwrap()
    assert held.status is ProfileReadBatchStatus.AWAITING_HES_DATA
    assert held.completed_at_utc is None

    _ = (
        await repo.mark_command_terminal(
            command_id=cmds[0].id,
            status=ProfileReadCommandStatus.SUCCESS,
            attempts_used=1,
            records_published=3,
            delivery_ledger_id=None,
            status_delivery_ledger_id=None,
            bronze_uri="s3://bronze/callback.json",
            hes_vendor="zonos",
            hes_connection_id=None,
            error_code=None,
            error_message=None,
            now_utc=_T0 + timedelta(seconds=10),
        )
    ).unwrap()
    completed = (
        await repo.finalize_batch(batch_id=batch.id, now_utc=_T0 + timedelta(seconds=11))
    ).unwrap()
    assert completed.status is ProfileReadBatchStatus.COMPLETED
    assert completed.succeeded_count == 1
    assert completed.completed_at_utc is not None

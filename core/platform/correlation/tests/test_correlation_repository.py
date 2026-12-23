"""Narrow integration tests for SqlAlchemyCorrelationRepository against PostgreSQL 16."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from correlation import (
    DatabaseProviderCorrelationRepository,
    SqlAlchemyCorrelationRepository,
    WorkflowCorrelation,
)
from database import DatabaseProvider, SessionProviderPort
from seedwork import generate_id

_NOW = datetime(2026, 6, 1, 15, 0, 0, tzinfo=UTC)


@pytest_asyncio.fixture
async def correlation_db_session() -> AsyncIterator[AsyncSession]:
    url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    provider = DatabaseProvider.from_url(url)
    try:
        async with provider.engine.connect() as connection:
            outer_tx = await connection.begin()
            session = AsyncSession(
                bind=connection,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            )
            try:
                yield session
            finally:
                await session.close()
                await outer_tx.rollback()
    finally:
        await provider.close()


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_register_upserts_idempotently_by_module_key(
    correlation_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyCorrelationRepository(correlation_db_session)
    corr_key = generate_id("k")
    first = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key=corr_key,
        workflow_id="wf-initial",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        connection_id="conn-1",
        vendor="zonos",
        clock=lambda: _NOW,
    )
    res1 = await repo.register(first)
    assert res1.is_ok

    updated_input = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key=corr_key,
        workflow_id="wf-updated",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        secondary_key="hes-99",
        clock=lambda: _NOW + timedelta(seconds=30),
    )
    res2 = await repo.register(updated_input)
    assert res2.is_ok
    stored = res2.unwrap()
    assert stored.id == first.id
    assert stored.workflow_id == "wf-updated"
    assert stored.secondary_key == "hes-99"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_attach_secondary_key_enables_secondary_lookup(
    correlation_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyCorrelationRepository(correlation_db_session)
    corr_key = generate_id("k")
    sec_key = generate_id("sec")
    rec = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key=corr_key,
        workflow_id="wf-sec",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        connection_id="conn-z",
        vendor="zonos",
        clock=lambda: _NOW,
    )
    assert (await repo.register(rec)).is_ok

    attach_res = await repo.attach_secondary_key(
        module_name="energy",
        correlation_key=corr_key,
        secondary_key=sec_key,
        updated_at_utc=_NOW + timedelta(seconds=5),
    )
    assert attach_res.is_ok
    found = await repo.find_by_secondary_key(
        secondary_key=sec_key,
        module_name="energy",
        connection_id="conn-z",
    )
    assert found is not None
    assert found.workflow_id == "wf-sec"

    wrong_conn = await repo.find_by_secondary_key(
        secondary_key=sec_key,
        module_name="energy",
        connection_id="conn-other",
    )
    assert wrong_conn is None


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_mark_terminal_excludes_row_from_active_group_lookup(
    correlation_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyCorrelationRepository(correlation_db_session)
    group_key = generate_id("acct")
    k1 = generate_id("k1")
    k2 = generate_id("k2")
    for key, wf_id in ((k1, "wf-g1"), (k2, "wf-g2")):
        res = await repo.register(
            WorkflowCorrelation.create(
                module_name="energy",
                correlation_key=key,
                group_key=group_key,
                workflow_id=wf_id,
                workflow_type="energy.RemoteDisconnectBatchWorkflow",
                signal_name="payment_cleared",
                clock=lambda: _NOW,
            )
        )
        assert res.is_ok

    term_res = await repo.mark_terminal(module_name="energy", correlation_key=k1)
    assert term_res.is_ok and term_res.unwrap() is True

    active = await repo.list_active_by_group_key(group_key=group_key, module_name="energy")
    assert [r.workflow_id for r in active] == ["wf-g2"]


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_record_late_signal_increments_persisted_counter(
    correlation_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyCorrelationRepository(correlation_db_session)
    rec = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key=generate_id("late"),
        workflow_id="wf-late",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        clock=lambda: _NOW,
    )
    assert (await repo.register(rec)).is_ok

    late_res = await repo.record_late_signal(
        correlation_id=rec.id,
        payload={"status": "EXPIRED_LATE"},
        received_at_utc=_NOW + timedelta(hours=1),
    )
    assert late_res.is_ok and late_res.unwrap() is True

    loaded = await repo.get_by_id(rec.id)
    assert loaded is not None
    assert loaded.late_signal_count == 1
    assert loaded.last_late_payload_json == {"status": "EXPIRED_LATE"}


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_prune_expired_removes_only_expired_rows_in_bounded_batch(
    correlation_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyCorrelationRepository(correlation_db_session)
    expired = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key=generate_id("exp"),
        workflow_id="wf-exp",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        expires_at_utc=_NOW - timedelta(days=1),
        clock=lambda: _NOW,
    )
    active = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key=generate_id("act"),
        workflow_id="wf-act",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        expires_at_utc=_NOW + timedelta(days=1),
        clock=lambda: _NOW,
    )
    assert (await repo.register(expired)).is_ok
    assert (await repo.register(active)).is_ok

    prune_res = await repo.prune_expired(cutoff_utc=_NOW, batch_size=100)
    assert prune_res.is_ok and prune_res.unwrap() >= 1
    assert await repo.get_by_id(expired.id) is None
    assert await repo.get_by_id(active.id) is not None


class _SingleSessionProvider(SessionProviderPort):
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        yield self._session

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        yield self._session

    @asynccontextmanager
    async def read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        yield self._session


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_database_provider_wrapper_executes_all_operations(
    correlation_db_session: AsyncSession,
) -> None:
    repo = DatabaseProviderCorrelationRepository(_SingleSessionProvider(correlation_db_session))
    key = generate_id("dp")
    sec = generate_id("dpsec")
    grp = generate_id("dpgrp")
    rec = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key=key,
        group_key=grp,
        workflow_id="wf-dp",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        expires_at_utc=_NOW - timedelta(minutes=1),
        clock=lambda: _NOW,
    )
    assert (await repo.register(rec)).is_ok
    assert (await repo.get_by_id(rec.id)) is not None
    assert (await repo.find_by_key(correlation_key=key, module_name="energy")) is not None
    assert (
        await repo.attach_secondary_key(
            module_name="energy",
            correlation_key=key,
            secondary_key=sec,
        )
    ).is_ok
    assert (await repo.find_by_secondary_key(secondary_key=sec, module_name="energy")) is not None
    assert len(await repo.list_active_by_group_key(group_key=grp, module_name="energy")) == 1
    assert (await repo.mark_terminal(module_name="energy", correlation_key=key)).is_ok
    assert (await repo.record_late_signal(correlation_id=rec.id, payload={"late": True})).is_ok
    assert (await repo.prune_expired(cutoff_utc=_NOW, batch_size=50)).is_ok

"""PG16 SAVEPOINT integration tests for zero-N+1 bulk workflow link binding & REPLAY links."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from correlation import (
    SqlAlchemyWorkflowLinkRepository,
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindStatus,
    WorkflowLinkKind,
    WorkflowLinkStatus,
)
from database import DatabaseProvider
from seedwork import generate_id

_NOW = datetime(2026, 12, 31, 12, 0, 0, tzinfo=UTC)


@pytest_asyncio.fixture
async def batch_links_session() -> AsyncIterator[AsyncSession]:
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


@pytest.mark.integration
@pytest.mark.asyncio
async def test_bulk_bind_classifies_lifecycle_outcomes_with_replay(
    batch_links_session: AsyncSession,
) -> None:
    repo = SqlAlchemyWorkflowLinkRepository(batch_links_session, clock=lambda: _NOW)
    parent_wf = f"wf-parent-{generate_id('t')}"
    k_ok = f"partner:{generate_id('ok')}"
    k_exp = f"partner:{generate_id('exp')}"
    k_orphan = f"partner:{generate_id('missing')}"

    links = (
        WorkflowLink.create(
            module_name="orders",
            root_workflow_id=parent_wf,
            parent_workflow_id=parent_wf,
            parent_workflow_type="DispatchOrderWorkflow",
            child_workflow_type="OrderCallbackWorkflow",
            link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
            status=WorkflowLinkStatus.WAITING,
            correlation_key=k_ok,
            item_label="Item-1",
            vendor="partner",
            expires_at_utc=_NOW + timedelta(minutes=10),
            clock=lambda: _NOW,
        ),
        WorkflowLink.create(
            module_name="orders",
            root_workflow_id=parent_wf,
            parent_workflow_id=parent_wf,
            parent_workflow_type="DispatchOrderWorkflow",
            child_workflow_type="OrderCallbackWorkflow",
            link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
            status=WorkflowLinkStatus.WAITING,
            correlation_key=k_exp,
            item_label="Item-2",
            vendor="partner",
            expires_at_utc=_NOW - timedelta(seconds=1),
            clock=lambda: _NOW,
        ),
    )
    reg = await repo.register_links(links)
    assert reg.is_ok and reg.unwrap() == 2

    reqs = (
        WorkflowLinkBatchBindRequest(
            correlation_key=k_ok,
            child_workflow_id="ig_trc_child_1",
            child_trace_id="ig_trc_child_1",
            vendor="partner",
        ),
        # In-batch duplicate for k_ok
        WorkflowLinkBatchBindRequest(
            correlation_key=k_ok,
            child_workflow_id="ig_trc_child_1_dup",
            child_trace_id="ig_trc_child_1_dup",
            vendor="partner",
        ),
        WorkflowLinkBatchBindRequest(
            correlation_key=k_exp,
            child_workflow_id="ig_trc_child_exp",
            child_trace_id="ig_trc_child_exp",
            vendor="partner",
        ),
        WorkflowLinkBatchBindRequest(
            correlation_key=k_orphan,
            child_workflow_id="ig_trc_child_orphan",
            child_trace_id="ig_trc_child_orphan",
            vendor="partner",
        ),
    )
    res = await repo.bind_children_by_correlation_keys(
        module_name="orders", requests=reqs, now_utc=_NOW
    )
    assert res.is_ok
    outcomes = res.unwrap()
    assert [o.status for o in outcomes] == [
        WorkflowLinkBindStatus.BOUND,
        WorkflowLinkBindStatus.DUPLICATE_RESPONSE,
        WorkflowLinkBindStatus.ALREADY_EXPIRED,
        WorkflowLinkBindStatus.NOT_FOUND,
    ]
    bound_link = outcomes[0].link
    assert bound_link is not None
    assert bound_link.child_workflow_id == "ig_trc_child_1"

    # Record late callback batch + REPLAY link (must NOT violate uq_pwl_active_corr_key!)
    late_res = await repo.record_late_response_links_batch(
        entries=(
            (outcomes[2].link, "ig_trc_child_exp", "OrderCallbackWorkflow", "ig_trc_child_exp"),
        ),  # type: ignore[arg-type]
        now_utc=_NOW,
    )
    assert late_res.is_ok and late_res.unwrap() == 1

    replay_res = await repo.record_replay_link(
        parent_link=bound_link,
        child_workflow_id="ig_trc_replay_1",
        child_workflow_type="OrderCallbackWorkflow",
        child_trace_id="ig_trc_replay_1",
        status=WorkflowLinkStatus.COMPLETED,
        now_utc=_NOW,
    )
    assert replay_res.is_ok
    assert replay_res.unwrap().link_kind is WorkflowLinkKind.REPLAY

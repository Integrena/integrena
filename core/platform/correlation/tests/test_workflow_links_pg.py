"""Layer-4 PG16 SAVEPOINT integration tests for WorkflowLinkRepositoryPort."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from correlation import (
    DatabaseProviderWorkflowLinkRepository,
    SqlAlchemyWorkflowLinkRepository,
    WorkflowLink,
    WorkflowLinkBindStatus,
    WorkflowLinkKind,
    WorkflowLinkStatus,
)
from database import DatabaseProvider, SessionProviderPort
from seedwork import generate_id

_NOW = datetime(2026, 9, 1, 12, 0, 0, tzinfo=UTC)


@pytest_asyncio.fixture
async def links_db_session() -> AsyncIterator[AsyncSession]:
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


def _make_waiting_link(
    *,
    parent_wf: str,
    corr_key: str,
    item_label: str = "Order #1001",
    connection_id: str = "conn-partner-a",
    vendor: str = "partner-alpha",
    created_at: datetime = _NOW,
    expires_at: datetime | None = None,
) -> WorkflowLink:
    return WorkflowLink.create(
        module_name="orders",
        root_workflow_id=parent_wf,
        parent_workflow_id=parent_wf,
        parent_workflow_type="orders.DispatchBatchWorkflow",
        child_workflow_type="orders.CallbackIngestWorkflow",
        link_kind=WorkflowLinkKind.ASYNC_RESPONSE,
        correlation_key=corr_key,
        secondary_key=f"ext-{corr_key}",
        item_label=item_label,
        waiting_on_label="Partner Webhook",
        root_trace_id=f"tr-{parent_wf}",
        connection_id=connection_id,
        vendor=vendor,
        expires_at_utc=expires_at or (created_at + timedelta(minutes=10)),
        clock=lambda: created_at,
    )


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_register_links_inserts_idempotently_by_active_correlation_key(
    links_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyWorkflowLinkRepository(links_db_session, clock=lambda: _NOW)
    parent_wf = generate_id("wf_parent")
    k1 = generate_id("corr")
    k2 = generate_id("corr")

    first = await repo.register_links(
        (
            _make_waiting_link(parent_wf=parent_wf, corr_key=k1, item_label="Item A"),
            _make_waiting_link(parent_wf=parent_wf, corr_key=k2, item_label="Item B"),
        )
    )
    assert first.is_ok and first.unwrap() == 2

    duplicate = await repo.register_links(
        (_make_waiting_link(parent_wf=parent_wf, corr_key=k1, item_label="Item A"),)
    )
    assert duplicate.is_ok and duplicate.unwrap() == 0


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_bind_child_covers_bound_resumed_duplicate_expired_scope_outcomes(
    links_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyWorkflowLinkRepository(links_db_session, clock=lambda: _NOW)
    parent_wf = generate_id("wf_parent")
    corr_live = generate_id("corr_live")
    corr_exp = generate_id("corr_exp")

    assert (
        await repo.register_links(
            (
                _make_waiting_link(parent_wf=parent_wf, corr_key=corr_live),
                _make_waiting_link(
                    parent_wf=parent_wf,
                    corr_key=corr_exp,
                    expires_at=_NOW - timedelta(seconds=1),
                ),
            )
        )
    ).is_ok

    # Cross-connection IDOR mismatch fails closed as NOT_FOUND.
    idor = (
        await repo.bind_child_by_correlation_key(
            module_name="orders",
            correlation_key=corr_live,
            child_workflow_id="wf-attacker",
            connection_id="conn-other",
            vendor="partner-alpha",
            now_utc=_NOW,
        )
    ).unwrap()
    assert idor.status is WorkflowLinkBindStatus.NOT_FOUND

    # First legitimate bind wins atomically.
    bound = (
        await repo.bind_child_by_correlation_key(
            module_name="orders",
            correlation_key=corr_live,
            child_workflow_id="wf-child-1",
            child_workflow_type="orders.CallbackIngestWorkflow",
            child_trace_id="tr-child-1",
            connection_id="conn-partner-a",
            vendor="partner-alpha",
            now_utc=_NOW + timedelta(seconds=5),
        )
    ).unwrap()
    assert bound.status is WorkflowLinkBindStatus.BOUND
    assert bound.link is not None
    assert bound.link.status is WorkflowLinkStatus.RUNNING
    assert bound.link.child_workflow_id == "wf-child-1"

    # Same child activity retry returns RESUMED_SELF.
    resumed = (
        await repo.bind_child_by_correlation_key(
            module_name="orders",
            correlation_key=corr_live,
            child_workflow_id="wf-child-1",
            connection_id="conn-partner-a",
            vendor="partner-alpha",
            now_utc=_NOW + timedelta(seconds=10),
        )
    ).unwrap()
    assert resumed.status is WorkflowLinkBindStatus.RESUMED_SELF

    # Different child response returns DUPLICATE_RESPONSE.
    dup = (
        await repo.bind_child_by_correlation_key(
            module_name="orders",
            correlation_key=corr_live,
            child_workflow_id="wf-child-2",
            connection_id="conn-partner-a",
            vendor="partner-alpha",
            now_utc=_NOW + timedelta(seconds=15),
        )
    ).unwrap()
    assert dup.status is WorkflowLinkBindStatus.DUPLICATE_RESPONSE

    # Expired link returns ALREADY_EXPIRED and allows recording late audit row.
    expired = (
        await repo.bind_child_by_correlation_key(
            module_name="orders",
            correlation_key=corr_exp,
            child_workflow_id="wf-late-1",
            connection_id="conn-partner-a",
            vendor="partner-alpha",
            now_utc=_NOW,
        )
    ).unwrap()
    assert expired.status is WorkflowLinkBindStatus.ALREADY_EXPIRED
    assert expired.link is not None

    late_res = await repo.record_late_response_link(
        parent_link=expired.link,
        child_workflow_id="wf-late-1",
        child_workflow_type="orders.CallbackIngestWorkflow",
        child_trace_id="tr-late-1",
        now_utc=_NOW + timedelta(seconds=20),
    )
    assert late_res.is_ok
    assert late_res.unwrap().status is WorkflowLinkStatus.LATE_SUPPRESSED


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_claim_expired_reconcile_terminal_run_tree_pagination(
    links_db_session: AsyncSession,
) -> None:
    repo = DatabaseProviderWorkflowLinkRepository(
        _SingleSessionProvider(links_db_session),
        clock=lambda: _NOW,
    )
    parent_wf = generate_id("wf_tree")
    keys = [generate_id(f"k{i}") for i in range(4)]
    expiries = [
        _NOW + timedelta(minutes=10),
        _NOW + timedelta(minutes=10),
        _NOW - timedelta(seconds=10),
        _NOW + timedelta(minutes=10),
    ]
    links = [
        _make_waiting_link(
            parent_wf=parent_wf,
            corr_key=keys[i],
            item_label=f"Item-{i}",
            created_at=_NOW + timedelta(seconds=i),
            expires_at=expiries[i],
        )
        for i in range(4)
    ]
    assert (await repo.register_links(links)).unwrap() == 4

    # Bind keys[0] & keys[1], reconcile keys[0]=COMPLETED and keys[1]=FAILED.
    c0 = generate_id("wf_child_ok")
    c1 = generate_id("wf_child_fail")
    assert (
        await repo.bind_child_by_correlation_key(
            module_name="orders",
            correlation_key=keys[0],
            child_workflow_id=c0,
            now_utc=_NOW,
        )
    ).unwrap().status is WorkflowLinkBindStatus.BOUND
    assert (
        await repo.bind_child_by_correlation_key(
            module_name="orders",
            correlation_key=keys[1],
            child_workflow_id=c1,
            now_utc=_NOW,
        )
    ).unwrap().status is WorkflowLinkBindStatus.BOUND

    reconciled = (
        await repo.reconcile_terminal_children(
            child_statuses={
                c0: (WorkflowLinkStatus.COMPLETED, _NOW + timedelta(seconds=30)),
                c1: (WorkflowLinkStatus.FAILED, _NOW + timedelta(seconds=31)),
            },
            now_utc=_NOW + timedelta(seconds=35),
        )
    ).unwrap()
    assert reconciled == 2

    # Claim expired link (keys[2]); second claim returns empty.
    claimed = (await repo.claim_expired_waiting_links(module_name="orders", now_utc=_NOW)).unwrap()
    assert any(item.correlation_key == keys[2] for item in claimed)
    claimed_again = (
        await repo.claim_expired_waiting_links(module_name="orders", now_utc=_NOW)
    ).unwrap()
    assert not any(item.correlation_key == keys[2] for item in claimed_again)

    # Verify parent tree rollup + keyset pagination.
    page1 = (await repo.get_run_tree(workflow_id=parent_wf, limit=2)).unwrap()
    assert page1.parent_link is None
    assert page1.counts.waiting == 1
    assert page1.counts.completed == 1
    assert page1.counts.failed == 1
    assert page1.counts.expired == 1
    assert len(page1.items) == 2
    assert page1.next_cursor is not None

    page2 = (
        await repo.get_run_tree(workflow_id=parent_wf, limit=2, cursor=page1.next_cursor)
    ).unwrap()
    assert len(page2.items) == 2
    assert page2.next_cursor is None
    assert len({i.id for i in (*page1.items, *page2.items)}) == 4

    # Verify child tree points back to parent.
    child_tree = (await repo.get_run_tree(workflow_id=c0)).unwrap()
    assert child_tree.parent_link is not None
    assert child_tree.parent_link.parent_workflow_id == parent_wf

    # Verify waiting count rollup + correlation search.
    waiting_map = (await repo.count_waiting_by_parent_workflow_type()).unwrap()
    assert waiting_map.get("orders.DispatchBatchWorkflow", 0) >= 1

    hits = (await repo.search_by_correlation(query=keys[0])).unwrap()
    assert len(hits) == 1
    assert hits[0].child_workflow_id == c0


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_bind_by_secondary_key_fallback_pg(links_db_session: AsyncSession) -> None:
    repo = SqlAlchemyWorkflowLinkRepository(links_db_session, clock=lambda: _NOW)
    parent_wf = generate_id("wf_sec")
    corr_key = generate_id("vendor_corr")
    link = _make_waiting_link(parent_wf=parent_wf, corr_key=corr_key)
    assert (await repo.register_links((link,))).unwrap() == 1

    # Bind using secondary_key (`ext-{corr_key}`) instead of primary correlation_key.
    bound = (
        await repo.bind_child_by_correlation_key(
            module_name="orders",
            correlation_key=f"ext-{corr_key}",
            child_workflow_id="wf-child-sec-1",
            child_workflow_type="orders.CallbackIngestWorkflow",
            connection_id="conn-partner-a",
            vendor="partner-alpha",
            now_utc=_NOW + timedelta(seconds=5),
        )
    ).unwrap()
    assert bound.status is WorkflowLinkBindStatus.BOUND
    assert bound.link is not None
    assert bound.link.correlation_key == corr_key
    assert bound.link.child_workflow_id == "wf-child-sec-1"


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_cancel_waiting_links_by_parent_suppresses_late_response_pg(
    links_db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyWorkflowLinkRepository(links_db_session, clock=lambda: _NOW)
    parent_wf = generate_id("wf_cancel")
    k1 = generate_id("corr_can_1")
    k2 = generate_id("corr_can_2")
    assert (
        await repo.register_links(
            (
                _make_waiting_link(parent_wf=parent_wf, corr_key=k1),
                _make_waiting_link(parent_wf=parent_wf, corr_key=k2),
            )
        )
    ).unwrap() == 2

    cancelled_count = (
        await repo.cancel_waiting_links_by_parent(
            parent_workflow_id=parent_wf, now_utc=_NOW + timedelta(seconds=10)
        )
    ).unwrap()
    assert cancelled_count == 2

    tree = (await repo.get_run_tree(workflow_id=parent_wf)).unwrap()
    assert tree.counts.cancelled == 2
    assert tree.counts.waiting == 0
    assert tree.counts.total == 2

    # Subsequent response against cancelled link returns ALREADY_EXPIRED (late suppressed).
    late = (
        await repo.bind_child_by_correlation_key(
            module_name="orders",
            correlation_key=k1,
            child_workflow_id="wf-late-after-cancel",
            connection_id="conn-partner-a",
            vendor="partner-alpha",
            now_utc=_NOW + timedelta(seconds=20),
        )
    ).unwrap()
    assert late.status is WorkflowLinkBindStatus.ALREADY_EXPIRED
    assert late.link is not None
    assert late.link.status is WorkflowLinkStatus.CANCELLED

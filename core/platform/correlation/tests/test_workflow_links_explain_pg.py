"""Layer-4 PG16 EXPLAIN plan gates for hot platform_workflow_links queries and retention."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider


@pytest_asyncio.fixture
async def explain_db_session() -> AsyncIterator[AsyncSession]:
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


async def _explain(session: AsyncSession, sql: str, params: dict[str, object]) -> str:
    rows = (await session.execute(text(f"EXPLAIN (FORMAT TEXT) {sql}"), params)).scalars().all()
    return "\n".join(rows)


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_workflow_links_run_tree_parent_lookups_avoid_sort(
    explain_db_session: AsyncSession,
) -> None:
    await explain_db_session.execute(text("SET LOCAL enable_seqscan = off"))
    tree_plan = await _explain(
        explain_db_session,
        "SELECT id FROM platform_workflow_links "
        "WHERE parent_workflow_id = :wf_id ORDER BY created_at_utc DESC, id DESC LIMIT 20",
        {"wf_id": "wf-explain-probe"},
    )
    assert "ix_pwl_parent_created" in tree_plan
    assert "Sort" not in tree_plan

    parent_plan = await _explain(
        explain_db_session,
        "SELECT id FROM platform_workflow_links "
        "WHERE child_workflow_id = :wf_id ORDER BY created_at_utc DESC, id DESC LIMIT 1",
        {"wf_id": "wf-child-probe"},
    )
    assert "ix_pwl_child_wf" in parent_plan
    assert "Sort" not in parent_plan


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_workflow_links_search_retention_use_index_scans(
    explain_db_session: AsyncSession,
) -> None:
    await explain_db_session.execute(text("SET LOCAL enable_seqscan = off"))
    search_plan = await _explain(
        explain_db_session,
        "SELECT id FROM platform_workflow_links "
        "WHERE correlation_key = :q OR secondary_key = :q OR item_label = :q "
        "   OR root_trace_id = :q OR child_trace_id = :q "
        "   OR parent_workflow_id = :q OR child_workflow_id = :q LIMIT 25",
        {"q": "probe-key"},
    )
    assert "Seq Scan" not in search_plan
    assert "Bitmap Index Scan" in search_plan or "Index" in search_plan

    await explain_db_session.execute(text("SET LOCAL enable_bitmapscan = off"))
    retention_plan = await _explain(
        explain_db_session,
        "SELECT ctid FROM platform_workflow_links "
        "WHERE created_at_utc < :cutoff AND status NOT IN ('WAITING', 'RUNNING') "
        "ORDER BY created_at_utc ASC LIMIT 1000 FOR UPDATE SKIP LOCKED",
        {"cutoff": datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)},
    )
    assert "ix_pwl_terminal_created_at" in retention_plan
    assert "Seq Scan" not in retention_plan
    assert "Sort" not in retention_plan

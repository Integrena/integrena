"""PostgreSQL 16 EXPLAIN (ANALYZE, BUFFERS) index-scan regression gates for Layer-1 hot tables."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Mapping

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider

_MAX_HOT_QUERY_EXECUTION_MS = 25.0
_INDEX_SCAN_TYPES: frozenset[str] = frozenset(
    {"Index Scan", "Index Only Scan", "Bitmap Index Scan"}
)


@pytest_asyncio.fixture
async def db_session() -> AsyncIterator[AsyncSession]:
    """Yield a rolled-back outer transaction + SAVEPOINT AsyncSession for plan verification."""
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


def _collect_plan_nodes(
    plan_node: Mapping[str, object],
) -> list[tuple[str, str | None, int, int]]:
    found: list[tuple[str, str | None, int, int]] = []
    node_type = plan_node.get("Node Type")
    relation = plan_node.get("Relation Name")
    actual_rows = plan_node.get("Actual Rows")
    shared_hit = plan_node.get("Shared Hit Blocks")
    shared_read = plan_node.get("Shared Read Blocks")
    rows_int = int(actual_rows) if isinstance(actual_rows, int | float) else 0
    blocks_int = (int(shared_hit) if isinstance(shared_hit, int | float) else 0) + (
        int(shared_read) if isinstance(shared_read, int | float) else 0
    )
    if isinstance(node_type, str):
        found.append(
            (node_type, relation if isinstance(relation, str) else None, rows_int, blocks_int)
        )
    children = plan_node.get("Plans")
    if isinstance(children, list):
        for child in children:
            if isinstance(child, Mapping):
                found.extend(_collect_plan_nodes(child))
    return found


async def _assert_indexed_hot_query(
    session: AsyncSession,
    *,
    table_name: str,
    sql: str,
    params: Mapping[str, object],
) -> None:
    raw = (
        await session.execute(text(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}"), params)
    ).scalar_one()
    assert isinstance(raw, list) and len(raw) == 1
    top = raw[0]
    assert isinstance(top, Mapping)
    exec_ms = top.get("Execution Time")
    assert isinstance(exec_ms, int | float)
    assert float(exec_ms) < _MAX_HOT_QUERY_EXECUTION_MS, (
        f"Hot query on '{table_name}' exceeded {_MAX_HOT_QUERY_EXECUTION_MS} ms "
        f"(actual={exec_ms:.2f} ms)"
    )
    root_plan = top.get("Plan")
    assert isinstance(root_plan, Mapping)
    nodes = _collect_plan_nodes(root_plan)
    scan_types = {nt for nt, _, _, _ in nodes}
    non_empty_seq_scans = [
        rel for nt, rel, rows, blocks in nodes if nt == "Seq Scan" and (rows > 0 or blocks > 0)
    ]
    assert scan_types & _INDEX_SCAN_TYPES, (
        f"Query on '{table_name}' did not use an index scan; plan nodes={nodes}"
    )
    assert not non_empty_seq_scans, (
        f"Query on '{table_name}' regressed to Seq Scan on populated relation(s) "
        f"{non_empty_seq_scans}: {nodes}"
    )


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_explain_workflow_executions_index_uses_index_scan(db_session: AsyncSession) -> None:
    await db_session.execute(
        text(
            """
            INSERT INTO workflow_executions_index (
                workflow_id, run_id, workflow_type, status, task_queue,
                start_time_utc, history_length, synced_at_utc
            )
            SELECT
                'explain-wf-' || g,
                'run-' || g,
                CASE WHEN g % 40 = 0 THEN 'sample.TargetWorkflow' ELSE 'sample.OtherWorkflow-' || (g % 25) END,
                'COMPLETED',
                'default',
                now() - make_interval(secs => g),
                10,
                now()
            FROM generate_series(1, 2000) AS g
            ON CONFLICT (workflow_id) DO NOTHING
            """
        )
    )
    await db_session.execute(text("ANALYZE workflow_executions_index"))
    await _assert_indexed_hot_query(
        db_session,
        table_name="workflow_executions_index",
        sql="""
            SELECT workflow_id, run_id, workflow_type, status, start_time_utc
            FROM workflow_executions_index
            WHERE workflow_type = :wf_type
            ORDER BY start_time_utc DESC NULLS LAST, workflow_id DESC
            LIMIT 1
        """,
        params={"wf_type": "sample.TargetWorkflow"},
    )


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_explain_raw_event_audit_trace_lookup_uses_index_scan(
    db_session: AsyncSession,
) -> None:
    await db_session.execute(
        text(
            """
            INSERT INTO raw_event_audit (
                id, source_system, event_type, trace_id, payload_sha256,
                payload_bytes, request_payload_json, status, received_at_utc
            )
            SELECT
                'ig_raw_exp_' || g,
                'partner-explain',
                'record.created',
                'ig_trc_exp_' || g,
                lpad(md5(g::text) || md5((g + 1)::text), 64, '0'),
                16,
                '{"ok": true}'::jsonb,
                'NORMALIZED',
                now() - make_interval(secs => g)
            FROM generate_series(1, 2000) AS g
            ON CONFLICT (id) DO NOTHING
            """
        )
    )
    await db_session.execute(text("ANALYZE raw_event_audit"))
    await _assert_indexed_hot_query(
        db_session,
        table_name="raw_event_audit",
        sql="""
            SELECT id, status, trace_id
            FROM raw_event_audit
            WHERE trace_id = :trace_id
            ORDER BY received_at_utc DESC, id DESC
            LIMIT 50
        """,
        params={"trace_id": "ig_trc_exp_1500"},
    )


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_explain_delivery_ledger_idempotency_lookup_uses_index_scan(
    db_session: AsyncSession,
) -> None:
    await db_session.execute(
        text(
            """
            INSERT INTO delivery_ledger (
                id, idempotency_key, target_system, transport, status,
                payload_sha256, request_payload_json, created_at_utc, updated_at_utc, delivered_at_utc
            )
            SELECT
                'ig_dlv_exp_' || g,
                'idem-exp-' || g,
                'partner-downstream',
                'REST',
                'DELIVERED',
                lpad(md5(g::text) || md5((g + 2)::text), 64, '0'),
                '{"ok": true}'::jsonb,
                now() - make_interval(secs => g),
                now(),
                now()
            FROM generate_series(1, 2000) AS g
            ON CONFLICT (id) DO NOTHING
            """
        )
    )
    await db_session.execute(text("ANALYZE delivery_ledger"))
    await _assert_indexed_hot_query(
        db_session,
        table_name="delivery_ledger",
        sql="SELECT id, status FROM delivery_ledger WHERE idempotency_key = :idem_key",
        params={"idem_key": "idem-exp-1500"},
    )


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_explain_webhook_endpoints_slug_lookup_uses_index_scan(
    db_session: AsyncSession,
) -> None:
    await db_session.execute(
        text(
            """
            INSERT INTO webhook_endpoints (
                id, endpoint_slug, name, verification_strategy, primary_secret_ref, is_active
            )
            SELECT
                'wh_exp_' || g,
                'partner-slug-exp-' || g,
                'Partner Endpoint ' || g,
                'HMAC_SHA256',
                'secret/exp-' || g,
                true
            FROM generate_series(1, 1000) AS g
            ON CONFLICT (id) DO NOTHING
            """
        )
    )
    await db_session.execute(text("ANALYZE webhook_endpoints"))
    await _assert_indexed_hot_query(
        db_session,
        table_name="webhook_endpoints",
        sql="SELECT id, endpoint_slug, is_active FROM webhook_endpoints WHERE endpoint_slug = :slug",
        params={"slug": "partner-slug-exp-500"},
    )


@pytest.mark.narrow_integration
@pytest.mark.asyncio
async def test_explain_trace_events_lookup_uses_index_scan(db_session: AsyncSession) -> None:
    await db_session.execute(
        text(
            """
            INSERT INTO trace_events (
                id, trace_id, event_type, actor, created_at_utc
            )
            SELECT
                'ig_te_exp_' || g,
                'ig_trc_exp_' || g,
                'STAGE_COMPLETED',
                'SYSTEM',
                now() - make_interval(secs => g)
            FROM generate_series(1, 2000) AS g
            ON CONFLICT DO NOTHING
            """
        )
    )
    await db_session.execute(text("ANALYZE trace_events"))
    await _assert_indexed_hot_query(
        db_session,
        table_name="trace_events",
        sql="""
            SELECT id, trace_id, event_type, created_at_utc
            FROM trace_events
            WHERE trace_id = :trace_id
            ORDER BY created_at_utc DESC
            LIMIT 50
        """,
        params={"trace_id": "ig_trc_exp_1500"},
    )

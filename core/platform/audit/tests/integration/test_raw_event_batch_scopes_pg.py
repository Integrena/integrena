"""Narrow PostgreSQL SAVEPOINT tests for RawEventAudit batch persistence and source-scope queries."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from audit import (
    DatabaseProviderRawEventRepository,
    RawEventAudit,
    RawEventSourceScope,
    RawEventStatus,
)
from database import DatabaseProvider


def _make_raw(
    *,
    source_system: str,
    event_type: str,
    trace_id: str,
    dedup_key: str | None = None,
    received_at_utc: datetime,
) -> RawEventAudit:
    body = f"{source_system}:{event_type}:{trace_id}".encode()
    return RawEventAudit.received(
        source_system=source_system,
        event_type=event_type,
        external_dedup_key=dedup_key,
        payload_sha256=hashlib.sha256(body).hexdigest(),
        payload_bytes=len(body),
        trace_id=trace_id,
        correlation_id=f"corr-{trace_id}",
        http_status_code=202,
        request_payload_json={"trace_id": trace_id},
        received_at_utc=received_at_utc,
    ).unwrap()


@pytest.mark.narrow_integration
async def test_raw_event_save_batch_persists_inserts_updates_pg(
    savepoint_db_provider: DatabaseProvider,
) -> None:
    repo = DatabaseProviderRawEventRepository(savepoint_db_provider)
    now = datetime(2026, 6, 4, 10, 0, tzinfo=UTC)

    empty_res = await repo.save_batch(())
    assert empty_res.is_ok
    assert empty_res.unwrap() == 0

    ev1 = _make_raw(
        source_system="pg-batch-hook",
        event_type="record.updated",
        trace_id="ig_trc_batch_1",
        dedup_key="dk-batch-1",
        received_at_utc=now,
    )
    ev2 = _make_raw(
        source_system="pg-batch-hook",
        event_type="record.updated",
        trace_id="ig_trc_batch_2",
        dedup_key="dk-batch-2",
        received_at_utc=now + timedelta(seconds=1),
    )
    ins_res = await repo.save_batch((ev1, ev2))
    assert ins_res.is_ok
    assert ins_res.unwrap() == 2

    ev1_norm = ev1.mark_normalized(processed_at_utc=now + timedelta(seconds=2)).unwrap()
    ev2_quar = ev2.mark_quarantined(
        reason_code="MISSING_KEY",
        processed_at_utc=now + timedelta(seconds=2),
        http_status_code=422,
        response_payload_json={"error": "missing key"},
    ).unwrap()
    upd_res = await repo.save_batch((ev1_norm, ev2_quar))
    assert upd_res.is_ok
    assert upd_res.unwrap() == 2

    loaded_1 = await repo.get_by_id(ev1.id)
    loaded_2 = await repo.get_by_id(ev2.id)
    assert loaded_1 is not None and loaded_1.status is RawEventStatus.NORMALIZED
    assert loaded_2 is not None and loaded_2.status is RawEventStatus.QUARANTINED
    assert loaded_2.quarantine_reason_code == "MISSING_KEY"

    # Invalid transition (terminal -> RECEIVED) fails cleanly
    invalid_res = await repo.save_batch((replace(ev1_norm, status=RawEventStatus.RECEIVED),))
    assert invalid_res.is_err

    # Duplicate external_dedup_key returns ConflictError cleanly
    dup = _make_raw(
        source_system="pg-batch-hook",
        event_type="record.updated",
        trace_id="ig_trc_batch_dup",
        dedup_key="dk-batch-1",
        received_at_utc=now + timedelta(seconds=3),
    )
    dup_res = await repo.save_batch((dup,))
    assert dup_res.is_err


@pytest.mark.narrow_integration
async def test_raw_event_source_scope_queries_isolate_multiplexed_routes_pg(
    savepoint_db_provider: DatabaseProvider,
) -> None:
    repo = DatabaseProviderRawEventRepository(savepoint_db_provider)
    now = datetime(2026, 6, 4, 11, 0, tzinfo=UTC)

    ev_a_ok = (
        _make_raw(
            source_system="mx-hook",
            event_type="alpha.updated",
            trace_id="ig_trc_mx_a_ok",
            received_at_utc=now,
        )
        .mark_normalized(processed_at_utc=now + timedelta(seconds=1))
        .unwrap()
    )
    ev_a_bad = (
        _make_raw(
            source_system="mx-hook",
            event_type="alpha.updated",
            trace_id="ig_trc_mx_a_bad",
            received_at_utc=now + timedelta(seconds=2),
        )
        .mark_quarantined(
            reason_code="BAD_ALPHA",
            processed_at_utc=now + timedelta(seconds=3),
            http_status_code=422,
        )
        .unwrap()
    )
    ev_b = (
        _make_raw(
            source_system="mx-hook",
            event_type="beta.updated",
            trace_id="ig_trc_mx_b",
            received_at_utc=now + timedelta(seconds=4),
        )
        .mark_quarantined(
            reason_code="BAD_BETA",
            processed_at_utc=now + timedelta(seconds=5),
            http_status_code=422,
        )
        .unwrap()
    )
    assert (await repo.save_batch((ev_a_ok, ev_a_bad, ev_b))).is_ok

    assert await repo.list_by_source_scopes(()) == ((), 0)
    assert await repo.count_by_source_scopes(()) == 0

    alpha_scope = (RawEventSourceScope("mx-hook", "alpha.updated"),)
    items, total = await repo.list_by_source_scopes(alpha_scope, limit=10, offset=0)
    assert total == 2
    assert [ev.trace_id for ev in items] == ["ig_trc_mx_a_bad", "ig_trc_mx_a_ok"]
    assert await repo.count_by_source_scopes(alpha_scope, status=RawEventStatus.QUARANTINED) == 1

    # Exact trace_id lookup + empty-hit short-circuit
    found, found_total = await repo.list_by_source_scopes(
        alpha_scope, status=RawEventStatus.NORMALIZED, trace_id_query="ig_trc_mx_a_ok"
    )
    assert found_total == 1
    assert found[0].id == ev_a_ok.id
    assert await repo.list_by_source_scopes(alpha_scope, trace_id_query="ig_trc_missing") == (
        (),
        0,
    )

    # Wildcard scope returns all event types for the endpoint
    wild_items, wild_total = await repo.list_by_source_scopes(
        (RawEventSourceScope("mx-hook", "*"),)
    )
    assert wild_total == 3
    assert len(wild_items) == 3

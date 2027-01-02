"""PG16 SAVEPOINT integration tests for tiered hot/cold refs on raw_event_audit & delivery_ledger."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from audit import RawEventAudit, SqlAlchemyRawEventAuditRepository
from audit.stream_archive.ports import (
    BundleCodec,
    ColdBundleAttachment,
    ColdBundleRef,
    format_hot_audit_ref,
)
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryTransport,
    SqlAlchemyDeliveryLedgerRepository,
)
from seedwork import generate_id

_NOW = datetime(2026, 12, 31, 12, 0, 0, tzinfo=UTC)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_tiered_stream_audit_hot_ref_insert_with_cold_bundle_backfill(
    db_session: AsyncSession,
) -> None:
    raw_repo = SqlAlchemyRawEventAuditRepository(db_session)
    dlv_repo = SqlAlchemyDeliveryLedgerRepository(db_session)

    hot_refs = [
        format_hot_audit_ref(topic="integrena.audit.payloads", partition=0, offset=100 + i)
        for i in range(3)
    ]
    raw_events = []
    deliveries = []
    for idx, hot_ref in enumerate(hot_refs):
        trace_id = generate_id("ig_trc")
        sha = hashlib.sha256(f"raw-{idx}".encode()).hexdigest()
        ev = RawEventAudit.received(
            source_system="partner-alpha",
            event_type="callback.stream",
            payload_sha256=sha,
            payload_bytes=128,
            received_at_utc=_NOW,
            trace_id=trace_id,
            correlation_id=f"corr-{idx}",
            payload_hot_ref=hot_ref,
            source_stream_ref=f"kafka://inbound.callbacks/0@{idx}",
        ).unwrap()
        raw_events.append(ev)

        dlv = DeliveryLedgerEntry.delivered_direct(
            idempotency_key=f"test:direct:{trace_id}",
            target_system="downstream-kafka",
            transport=DeliveryTransport.KAFKA,
            payload_sha256=sha,
            record_count=1,
            delivered_at_utc=_NOW,
            entity_type="ITEM",
            entity_id=f"item-{idx}",
            contains_pii=False,
            trace_id=trace_id,
            correlation_id=trace_id,
            payload_hot_ref=hot_ref,
        ).unwrap()
        deliveries.append(dlv)

    raw_res = await raw_repo.save_batch(raw_events)
    assert raw_res.is_ok and raw_res.unwrap() == 3

    dlv_res = await dlv_repo.record_delivered_batch(deliveries)
    assert dlv_res.is_ok
    dlv_map = dlv_res.unwrap()
    assert len(dlv_map) == 3

    # Idempotent retry returns the exact same IDs without duplicating rows
    dlv_retry = await dlv_repo.record_delivered_batch(deliveries)
    assert dlv_retry.is_ok and dlv_retry.unwrap() == dlv_map

    # Bulk attach cold RustFS .igb byte-range refs
    bundle_uri = "s3://integrena/audit/stream_bundles/2026-12-31/ig_bnd_test.igb"
    attachments = [
        ColdBundleAttachment(
            payload_hot_ref=hot_ref,
            cold_ref=ColdBundleRef(
                bundle_uri=bundle_uri,
                byte_offset=idx * 256,
                byte_length=180,
                codec=BundleCodec.ZLIB,
                frame_sha256=hashlib.sha256(f"frame-{idx}".encode()).hexdigest(),
            ),
        )
        for idx, hot_ref in enumerate(hot_refs)
    ]

    raw_upd = await raw_repo.attach_cold_bundle_refs_batch(attachments)
    assert raw_upd.is_ok and raw_upd.unwrap() == 3
    dlv_upd = await dlv_repo.attach_cold_bundle_refs_batch(attachments)
    assert dlv_upd.is_ok and dlv_upd.unwrap() == 3

    # Verify persisted byte-range columns roundtrip through domain mappers
    loaded_raw = await raw_repo.get_by_id(raw_events[1].id)
    assert loaded_raw is not None
    assert loaded_raw.bronze_uri == bundle_uri
    assert loaded_raw.bronze_byte_offset == 256
    assert loaded_raw.bronze_byte_length == 180
    assert loaded_raw.bronze_codec == "ZLIB"
    assert loaded_raw.payload_hot_ref == hot_refs[1]

    loaded_dlv = await dlv_repo.get_by_id(deliveries[1].id)
    assert loaded_dlv is not None
    assert loaded_dlv.outbound_payload_uri == bundle_uri
    assert loaded_dlv.outbound_byte_offset == 256
    assert loaded_dlv.outbound_byte_length == 180
    assert loaded_dlv.outbound_codec == "ZLIB"

    # EXPLAIN gate: verify ix_raw_event_audit_hot_pending & ix_delivery_ledger_hot_pending exist
    idx_rows = (
        (
            await db_session.execute(
                text(
                    "SELECT indexname FROM pg_indexes "
                    "WHERE indexname IN ('ix_raw_event_audit_hot_pending', 'ix_delivery_ledger_hot_pending')"
                )
            )
        )
        .scalars()
        .all()
    )
    assert set(idx_rows) == {"ix_raw_event_audit_hot_pending", "ix_delivery_ledger_hot_pending"}

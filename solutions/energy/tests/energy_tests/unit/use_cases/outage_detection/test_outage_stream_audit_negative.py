"""Negative and Bronze-audit unit tests for Phase P2 direct-ingest OutageTelemetryStreamHandler (S-02..S-04)."""

from __future__ import annotations

import json
from collections.abc import Sequence

import pytest

from audit import RawEventStatus
from database import DatabaseError
from energy.domain.models import GridTopology, MeterTopologySnapshot, UtilityTopic
from energy.use_cases.outage_detection.stream_ingestion import OutageTelemetryStreamHandler
from pubsub import ConsumerVerdict
from strace import TraceEventType

from ..workflows._fakes import (
    FakeOmsPublisher,
    InMemoryMeterAssetRepo,
    InMemoryMeterEventRepo,
    make_meter_asset,
)
from ._outage_stream_fakes import (
    InMemoryBronzeStorage,
    InMemoryRawEventAuditRepo,
    InMemoryTraceRecordLinkRepo,
    InMemoryTraceRepo,
    make_outage_messages,
)


def _valid_payload(
    outage_id: str,
    serial: str,
    *,
    vendor: str = "landis_gyr",
    severity: str = "FEEDER",
    extra_pad: str | None = None,
) -> bytes:
    body: dict[str, object] = {
        "external_outage_id": outage_id,
        "meter_serial": serial,
        "hes_vendor": vendor,
        "detected_at_utc": "2026-06-01T10:00:00+00:00",
        "severity": severity,
    }
    if extra_pad is not None:
        body["details_json"] = {"blob": extra_pad}
    return json.dumps(body).encode("utf-8")


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_s02_nacks_batch_marks_audit_failed_on_oms_or_db_error() -> None:
    """S-02: DB or OMS transient errors NACK the entire batch (hold offset) and mark audit FAILED."""
    valid_msgs = make_outage_messages([(0, 1, _valid_payload("out-err-1", "M-1"), "M-1")])

    db_audit = InMemoryRawEventAuditRepo()
    db_traces = InMemoryTraceRepo()
    failing_db_repo = InMemoryMeterEventRepo(fail_upsert=True)
    db_handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=failing_db_repo,
        oms_publisher=FakeOmsPublisher(),
        raw_event_repo=db_audit,
        trace_repo=db_traces,
    )
    db_disp, db_stats = await db_handler.process_batch(valid_msgs, correlation_id="batch-db-err")
    assert db_disp.default_verdict is ConsumerVerdict.NACK
    assert db_stats.nacked_count == 1
    assert next(iter(db_audit.by_id.values())).status is RawEventStatus.FAILED
    assert db_traces.events[0].event_type == TraceEventType.FAILED.value

    oms_audit = InMemoryRawEventAuditRepo()
    oms_traces = InMemoryTraceRepo()
    oms_fail = FakeOmsPublisher(fail_publish=True)
    oms_handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=oms_fail,
        raw_event_repo=oms_audit,
        trace_repo=oms_traces,
    )
    multi_vendor_msgs = make_outage_messages(
        [
            (0, 1, _valid_payload("out-mv-1", "M-1", vendor="landis_gyr"), "M-1"),
            (0, 2, _valid_payload("out-mv-2", "M-2", vendor="itron"), "M-2"),
        ]
    )
    oms_disp, oms_stats = await oms_handler.process_batch(
        multi_vendor_msgs, correlation_id="batch-oms-503"
    )
    assert oms_disp.default_verdict is ConsumerVerdict.NACK
    assert oms_stats.nacked_count == 2
    saved = next(iter(oms_audit.by_id.values()))
    assert saved.status is RawEventStatus.FAILED
    assert saved.source_system == "hes_multi_vendor"
    assert oms_traces.events[0].event_type == TraceEventType.FAILED.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_s03_isolates_corrupt_conflict_frames_to_dlq() -> None:
    """S-03: Corrupt JSON and intra-batch identity conflicts REJECT only bad frames without blocking healthy ones."""
    meter_event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsPublisher()
    handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(
            [make_meter_asset("M-GOOD", service_point_id="SP-GOOD")],
            topologies=[
                GridTopology.create(service_point_code="SP-GOOD", feeder_id="FDR-GOOD").unwrap()
            ],
        ),
        meter_event_repo=meter_event_repo,
        oms_publisher=oms,
    )
    msgs = make_outage_messages(
        [
            (0, 1, _valid_payload("out-good-1", "M-GOOD"), "M-GOOD"),
            (0, 2, b"{corrupt-json", "M-BAD"),
            (0, 3, _valid_payload("out-good-1", "M-CONFLICT", vendor="itron"), "M-CONFLICT"),
        ]
    )

    disp, stats = await handler.process_batch(msgs)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.ACK
    assert disp.verdict_for(msgs[1]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(msgs[2]) is ConsumerVerdict.REJECT
    assert stats.received_count == 3
    assert stats.upserted_count == 1
    assert stats.published_count == 1
    assert stats.rejected_count == 2
    assert oms.published[0][1] == "FDR-GOOD"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_s03_all_corrupt_batch_quarantines_audit_rejects_all() -> None:
    raw_audit = InMemoryRawEventAuditRepo()
    traces = InMemoryTraceRepo()
    handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        raw_event_repo=raw_audit,
        trace_repo=traces,
    )
    msgs = make_outage_messages([(0, 1, b"not-json", "M-1"), (0, 2, b"[]", "M-2")])
    disp, stats = await handler.process_batch(msgs, correlation_id="batch-all-bad")
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(msgs[1]) is ConsumerVerdict.REJECT
    assert stats.upserted_count == 0
    assert stats.rejected_count == 2
    saved = next(iter(raw_audit.by_id.values()))
    assert saved.status is RawEventStatus.QUARANTINED
    assert traces.events[0].event_type == TraceEventType.FAILED.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_s04_spills_above_100kib_to_bronze_falls_back_on_s3_error() -> None:
    """S-04: >100 KiB batch spills untouched bytes to Bronze S3; S3 outage degrades to truncated inline."""
    large_msgs = make_outage_messages(
        [
            (
                0,
                i,
                _valid_payload(f"out-big-{i}", f"M-BIG-{i}", extra_pad="Z" * 12_000),
                f"M-BIG-{i}",
            )
            for i in range(12)
        ]
    )

    ok_audit = InMemoryRawEventAuditRepo()
    ok_storage = InMemoryBronzeStorage()
    ok_handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        raw_event_repo=ok_audit,
        object_storage=ok_storage,
    )
    disp, stats = await ok_handler.process_batch(large_msgs, correlation_id="batch-bronze-ok")
    assert disp.default_verdict is ConsumerVerdict.ACK
    assert stats.upserted_count == 12
    saved_ok = next(iter(ok_audit.by_id.values()))
    assert saved_ok.bronze_uri is not None
    assert saved_ok.bronze_uri in ok_storage.objects
    assert saved_ok.request_payload_json is None

    fallback_audit = InMemoryRawEventAuditRepo()
    failing_storage = InMemoryBronzeStorage(fail_put=True)
    fallback_handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        raw_event_repo=fallback_audit,
        object_storage=failing_storage,
    )
    disp_fb, _ = await fallback_handler.process_batch(large_msgs, correlation_id="batch-bronze-fb")
    assert disp_fb.default_verdict is ConsumerVerdict.ACK
    saved_fb = next(iter(fallback_audit.by_id.values()))
    assert saved_fb.bronze_uri is None
    assert saved_fb.request_payload_json is not None
    assert saved_fb.request_payload_json["truncated"] is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_never_downgrades_terminal_normalized_audit() -> None:
    raw_audit = InMemoryRawEventAuditRepo()
    msgs = make_outage_messages([(0, 1, _valid_payload("out-term-1", "M-T1"), "M-T1")])

    ok_handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        raw_event_repo=raw_audit,
    )
    await ok_handler.process_batch(
        msgs, correlation_id="batch-norm-1", source_topic=UtilityTopic.OUTAGES_REALTIME.value
    )
    assert next(iter(raw_audit.by_id.values())).status is RawEventStatus.NORMALIZED

    failing_handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(fail_publish=True),
        raw_event_repo=raw_audit,
    )
    disp, _ = await failing_handler.process_batch(
        msgs, correlation_id="batch-norm-1", source_topic=UtilityTopic.OUTAGES_REALTIME.value
    )
    assert disp.default_verdict is ConsumerVerdict.NACK
    assert next(iter(raw_audit.by_id.values())).status is RawEventStatus.NORMALIZED


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_nacks_on_retryable_trace_link_error_tolerates_trace_event_error() -> (
    None
):
    msgs = make_outage_messages([(0, 1, _valid_payload("out-ln-1", "M-L1"), "M-L1")])

    nack_handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        trace_record_link_repo=InMemoryTraceRecordLinkRepo(fail_retryable=True),
    )
    disp, stats = await nack_handler.process_batch(msgs)
    assert disp.default_verdict is ConsumerVerdict.NACK
    assert stats.nacked_count == 1

    resilient_handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        trace_repo=InMemoryTraceRepo(fail_save=True),
    )
    assert (await resilient_handler.handle_batch(msgs)).default_verdict is ConsumerVerdict.ACK
    assert (await resilient_handler.handle_batch(())).default_verdict is ConsumerVerdict.ACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_nacks_on_retryable_audit_save_or_topology_db_error() -> None:
    msgs = make_outage_messages([(0, 1, _valid_payload("out-aud-err", "M-A1"), "M-A1")])

    # 1. Retryable error on initial RawEventAudit save must NACK (zero silent audit drop)
    init_fail_handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        raw_event_repo=InMemoryRawEventAuditRepo(fail_on_save_call=1),
    )
    assert (await init_fail_handler.handle_batch(msgs)).default_verdict is ConsumerVerdict.NACK

    # 2. Retryable error on finalize RawEventAudit save must NACK (no stuck RECEIVED row)
    fin_fail_handler = OutageTelemetryStreamHandler(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        raw_event_repo=InMemoryRawEventAuditRepo(fail_on_save_call=2),
    )
    assert (await fin_fail_handler.handle_batch(msgs)).default_verdict is ConsumerVerdict.NACK

    # 3. DatabaseError during topology lookup marks RawEventAudit FAILED and NACKs batch
    class _FailingTopologyAssetRepo(InMemoryMeterAssetRepo):
        async def get_current_topology_by_serials(
            self, meter_serials: Sequence[str]
        ) -> dict[str, MeterTopologySnapshot]:
            _ = meter_serials
            raise DatabaseError("postgres connection reset")

    topo_audit = InMemoryRawEventAuditRepo()
    topo_handler = OutageTelemetryStreamHandler(
        meter_asset_repo=_FailingTopologyAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_publisher=FakeOmsPublisher(),
        raw_event_repo=topo_audit,
    )
    disp, stats = await topo_handler.process_batch(msgs, correlation_id="batch-topo-db-err")
    assert disp.default_verdict is ConsumerVerdict.NACK
    assert stats.nacked_count == 1
    assert next(iter(topo_audit.by_id.values())).status is RawEventStatus.FAILED

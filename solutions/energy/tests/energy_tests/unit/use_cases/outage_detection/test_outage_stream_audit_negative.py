"""Negative, DLQ, and Bronze-spill unit tests for real-time outage telemetry via Root-1 Ingress."""

from __future__ import annotations

import json
from collections.abc import Sequence

import pytest

from audit import RawEventStatus
from database import DatabaseError
from energy.domain.models import GridTopology, MeterTopologySnapshot
from energy.use_cases.outage_detection.activities import OutageEscalationActivities
from ingress import InboundPipelineRunner, InboundStreamBatchAdapter
from pubsub import ConsumerVerdict

from ..workflows._fakes import (
    FakeOmsTransport,
    InMemoryMeterAssetRepo,
    InMemoryMeterEventRepo,
    make_meter_asset,
)
from ._outage_stream_fakes import (
    InMemoryBronzeStorage,
    InMemoryRawEventAuditRepo,
    InMemoryTraceRecordLinkRepo,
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


def _build_adapter(
    *,
    meter_asset_repo: InMemoryMeterAssetRepo,
    meter_event_repo: InMemoryMeterEventRepo,
    oms_transport: FakeOmsTransport,
    raw_event_repo: InMemoryRawEventAuditRepo | None = None,
    object_storage: InMemoryBronzeStorage | None = None,
    trace_record_link_repo: InMemoryTraceRecordLinkRepo | None = None,
) -> InboundStreamBatchAdapter:
    acts = OutageEscalationActivities(
        meter_asset_repo=meter_asset_repo,
        meter_event_repo=meter_event_repo,
        oms_transport=oms_transport,
    )
    return InboundStreamBatchAdapter(
        binding=acts.build_inbound_binding(),
        pipeline=InboundPipelineRunner(
            raw_event_repo=raw_event_repo,
            delivery_ledger_repo=None,
            workflow_link_repo=None,
            trace_record_link_repo=trace_record_link_repo,
            object_storage=object_storage,
        ),
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_s02_nacks_batch_on_oms_or_db_error() -> None:
    """S-02: DB or OMS transient errors NACK the entire batch (hold Kafka offset)."""
    valid_msgs = make_outage_messages([(0, 1, _valid_payload("out-err-1", "M-1"), "M-1")])

    db_handler = _build_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(fail_upsert=True),
        oms_transport=FakeOmsTransport(),
    )
    db_disp = await db_handler.handle_batch(valid_msgs)
    assert db_disp.default_verdict is ConsumerVerdict.NACK

    oms_handler = _build_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_transport=FakeOmsTransport(fail_publish=True),
    )
    multi_vendor_msgs = make_outage_messages(
        [
            (0, 1, _valid_payload("out-mv-1", "M-1", vendor="landis_gyr"), "M-1"),
            (0, 2, _valid_payload("out-mv-2", "M-2", vendor="itron"), "M-2"),
        ]
    )
    oms_disp = await oms_handler.handle_batch(multi_vendor_msgs)
    assert oms_disp.default_verdict is ConsumerVerdict.NACK


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_s03_isolates_corrupt_conflict_frames_to_dlq() -> None:
    """S-03: Corrupt JSON and intra-batch identity conflicts REJECT only bad frames to DLQ."""
    meter_event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsTransport()
    handler = _build_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(
            [make_meter_asset("M-GOOD", service_point_id="SP-GOOD")],
            topologies=[
                GridTopology.create(service_point_code="SP-GOOD", feeder_id="FDR-GOOD").unwrap()
            ],
        ),
        meter_event_repo=meter_event_repo,
        oms_transport=oms,
    )
    msgs = make_outage_messages(
        [
            (0, 1, _valid_payload("out-good-1", "M-GOOD"), "M-GOOD"),
            (0, 2, b"{corrupt-json", "M-BAD"),
            (0, 3, _valid_payload("out-good-1", "M-CONFLICT", vendor="itron"), "M-CONFLICT"),
        ]
    )

    disp = await handler.handle_batch(msgs)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.ACK
    assert disp.verdict_for(msgs[1]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(msgs[2]) is ConsumerVerdict.REJECT
    assert len(meter_event_repo.records) == 1
    outages_wire = oms.published[0][2]["outages"]
    assert isinstance(outages_wire, list)
    assert isinstance(outages_wire[0], dict)
    assert outages_wire[0]["feederId"] == "FDR-GOOD"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_s03_all_corrupt_batch_quarantines_audit_rejects_all() -> None:
    raw_audit = InMemoryRawEventAuditRepo()
    handler = _build_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_transport=FakeOmsTransport(),
        raw_event_repo=raw_audit,
    )
    msgs = make_outage_messages([(0, 1, b"not-json", "M-1"), (0, 2, b"[]", "M-2")])
    disp = await handler.handle_batch(msgs)
    assert disp.verdict_for(msgs[0]) is ConsumerVerdict.REJECT
    assert disp.verdict_for(msgs[1]) is ConsumerVerdict.REJECT
    assert len(raw_audit.by_id) == 2
    assert all(ev.status is RawEventStatus.QUARANTINED for ev in raw_audit.by_id.values())


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_s04_spills_above_100kib_to_bronze_falls_back_on_s3_error() -> None:
    """S-04: >100 KiB payload spills to Bronze S3 via Root-1 Ingress; S3 failure truncates inline."""
    large_msgs = make_outage_messages(
        [(0, 1, _valid_payload("out-big-1", "M-BIG-1", extra_pad="Z" * 120_000), "M-BIG-1")]
    )

    ok_audit = InMemoryRawEventAuditRepo()
    ok_storage = InMemoryBronzeStorage()
    ok_handler = _build_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_transport=FakeOmsTransport(),
        raw_event_repo=ok_audit,
        object_storage=ok_storage,
    )
    disp = await ok_handler.handle_batch(large_msgs)
    assert disp.default_verdict is ConsumerVerdict.ACK
    saved_ok = next(iter(ok_audit.by_id.values()))
    assert saved_ok.bronze_uri is not None
    assert saved_ok.bronze_uri in ok_storage.objects
    assert saved_ok.request_payload_json is None

    fallback_audit = InMemoryRawEventAuditRepo()
    failing_storage = InMemoryBronzeStorage(fail_put=True)
    fallback_handler = _build_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_transport=FakeOmsTransport(),
        raw_event_repo=fallback_audit,
        object_storage=failing_storage,
    )
    disp_fb = await fallback_handler.handle_batch(large_msgs)
    assert disp_fb.default_verdict is ConsumerVerdict.ACK
    saved_fb = next(iter(fallback_audit.by_id.values()))
    assert saved_fb.bronze_uri is None
    assert saved_fb.request_payload_json is not None
    assert saved_fb.request_payload_json["truncated"] is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_nacks_on_retryable_trace_link_audit_or_topology_error() -> None:
    msgs = make_outage_messages([(0, 1, _valid_payload("out-ln-1", "M-L1"), "M-L1")])

    nack_links_handler = _build_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_transport=FakeOmsTransport(),
        trace_record_link_repo=InMemoryTraceRecordLinkRepo(fail_retryable=True),
    )
    assert (await nack_links_handler.handle_batch(msgs)).default_verdict is ConsumerVerdict.NACK

    nack_audit_handler = _build_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_transport=FakeOmsTransport(),
        raw_event_repo=InMemoryRawEventAuditRepo(fail_on_save_call=1),
    )
    assert (await nack_audit_handler.handle_batch(msgs)).default_verdict is ConsumerVerdict.NACK

    class _FailingTopologyAssetRepo(InMemoryMeterAssetRepo):
        async def get_current_topology_by_serials(
            self, meter_serials: Sequence[str]
        ) -> dict[str, MeterTopologySnapshot]:
            _ = meter_serials
            raise DatabaseError("postgres connection reset")

    topo_handler = _build_adapter(
        meter_asset_repo=_FailingTopologyAssetRepo(),
        meter_event_repo=InMemoryMeterEventRepo(),
        oms_transport=FakeOmsTransport(),
    )
    assert (await topo_handler.handle_batch(msgs)).default_verdict is ConsumerVerdict.NACK
    assert (await topo_handler.handle_batch(())).default_verdict is ConsumerVerdict.ACK

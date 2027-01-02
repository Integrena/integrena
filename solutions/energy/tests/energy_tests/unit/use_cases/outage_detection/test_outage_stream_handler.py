"""Unit tests for real-time outage telemetry via Root-1 Platform Ingress (S-01, S-05)."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime

import pytest

from audit import RawEventStatus
from energy.domain.models import (
    EnergyEntity,
    GridTopology,
    InboundMeterEvent,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy.use_cases.outage_detection.activities import OutageEscalationActivities
from ingress import InboundPipelineRunner, InboundStreamBatchAdapter
from pubsub import ConsumerVerdict
from strace import TRACE_ID_PREFIX

from ..workflows._fakes import (
    FakeOmsTransport,
    InMemoryMeterAssetRepo,
    InMemoryMeterEventRepo,
    make_meter_asset,
)
from ._outage_stream_fakes import (
    InMemoryRawEventAuditRepo,
    InMemoryTraceRecordLinkRepo,
    make_outage_messages,
)


def _build_stream_adapter(
    *,
    meter_asset_repo: InMemoryMeterAssetRepo,
    meter_event_repo: InMemoryMeterEventRepo,
    oms_transport: FakeOmsTransport,
    raw_event_repo: InMemoryRawEventAuditRepo | None = None,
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
        ),
    )


@pytest.mark.unit
@pytest.mark.sla
@pytest.mark.asyncio
async def test_outage_stream_handler_s01_storm_burst_groups_feeders_under_1s() -> None:
    """S-01: 1,000-meter storm burst processes via Root-1 Ingress in <1s with feeder-grouped OMS."""
    assets = [
        make_meter_asset(f"M-STORM-{i:04d}", service_point_id=f"SP-{i:04d}") for i in range(1000)
    ]
    topos = [
        GridTopology.create(
            service_point_code=f"SP-{i:04d}",
            feeder_id=f"FDR-{i % 10:02d}",
            transformer_id=f"TX-{i % 50:03d}",
        ).unwrap()
        for i in range(1000)
    ]
    meter_event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsTransport()
    handler = _build_stream_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(assets, topologies=topos),
        meter_event_repo=meter_event_repo,
        oms_transport=oms,
    )

    payloads = [
        (
            i % 4,
            i,
            json.dumps(
                {
                    "external_outage_id": f"storm-out-{i:04d}",
                    "meter_serial": f"M-STORM-{i:04d}",
                    "hes_vendor": "landis_gyr",
                    "detected_at_utc": "2026-06-01T10:00:00+00:00",
                    "severity": "FEEDER",
                }
            ).encode("utf-8"),
            f"M-STORM-{i:04d}",
        )
        for i in range(1000)
    ]
    t0 = time.perf_counter()
    disp = await handler.handle_batch(make_outage_messages(payloads))
    elapsed_s = time.perf_counter() - t0

    assert disp.default_verdict is ConsumerVerdict.ACK
    assert not disp.overrides
    assert len(meter_event_repo.records) == 1000
    assert len(oms.published) == 10
    assert elapsed_s < 1.0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_handler_chunks_unmapped_singles_into_batched_oms_calls() -> None:
    meter_event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsTransport()
    handler = _build_stream_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(),
        meter_event_repo=meter_event_repo,
        oms_transport=oms,
    )
    msgs = make_outage_messages(
        [
            (
                0,
                idx,
                json.dumps(
                    {
                        "external_outage_id": f"unmapped-{idx:03d}",
                        "meter_serial": f"UNKNOWN-{idx:03d}",
                        "hes_vendor": "landis_gyr",
                        "detected_at_utc": "2026-06-01T10:00:00+00:00",
                        "severity": "SINGLE_METER",
                    }
                ).encode("utf-8"),
                f"UNKNOWN-{idx:03d}",
            )
            for idx in range(250)
        ]
    )
    disp = await handler.handle_batch(msgs)
    assert disp.default_verdict is ConsumerVerdict.ACK
    assert len(meter_event_repo.records) == 250
    assert len(oms.published) == 3
    assert [
        len(p["outages"]) for _k, _eid, p in oms.published if isinstance(p["outages"], list)
    ] == [100, 100, 50]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_handler_deduplicates_skips_restored_groups_xfmr() -> None:
    meter_event_repo = InMemoryMeterEventRepo()
    restored = MeterEvent.from_inbound(
        InboundMeterEvent(
            external_event_id="out-restored-1",
            meter_serial="M-R1",
            hes_vendor="itron",
            detected_at_utc=datetime(2026, 6, 1, 9, 0, tzinfo=UTC),
            event_category=MeterEventCategory.OUTAGE,
            severity=MeterEventSeverity.SINGLE_METER,
        )
    ).unwrap()
    meter_event_repo.records["out-restored-1"] = restored
    (
        await meter_event_repo.mark_resolved(
            external_event_id="out-restored-1",
            resolved_at_utc=datetime(2026, 6, 1, 9, 30, tzinfo=UTC),
        )
    ).unwrap()

    oms = FakeOmsTransport()
    handler = _build_stream_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(
            [make_meter_asset("M-X1", service_point_id="SP-X1")],
            topologies=[
                GridTopology.create(service_point_code="SP-X1", transformer_id="TX-99").unwrap()
            ],
        ),
        meter_event_repo=meter_event_repo,
        oms_transport=oms,
    )
    msgs = make_outage_messages(
        [
            (
                0,
                1,
                json.dumps(
                    {
                        "external_outage_id": "out-dup-1",
                        "meter_serial": "M-X1",
                        "hes_vendor": "landis_gyr",
                        "detected_at_utc": "2026-06-01T10:05:00+00:00",
                        "severity": "SINGLE_METER",
                        "details_json": {"phase": "A"},
                    }
                ).encode("utf-8"),
                "M-X1",
            ),
            (
                0,
                2,
                json.dumps(
                    {
                        "external_outage_id": "out-dup-1",
                        "meter_serial": "M-X1",
                        "hes_vendor": "landis_gyr",
                        "detected_at_utc": "2026-06-01T10:00:00+00:00",
                        "severity": "TRANSFORMER",
                        "details_json": {"voltage": 0},
                    }
                ).encode("utf-8"),
                "M-X1",
            ),
            (
                0,
                3,
                json.dumps(
                    {
                        "external_outage_id": "out-restored-1",
                        "meter_serial": "M-R1",
                        "hes_vendor": "itron",
                        "detected_at_utc": "2026-06-01T09:00:00+00:00",
                        "severity": "SINGLE_METER",
                    }
                ).encode("utf-8"),
                "M-R1",
            ),
        ]
    )

    disp = await handler.handle_batch(msgs)
    assert disp.default_verdict is ConsumerVerdict.ACK
    assert not disp.overrides
    merged_rec = meter_event_repo.records["out-dup-1"]
    assert merged_rec.severity is MeterEventSeverity.TRANSFORMER
    assert merged_rec.transformer_id == "TX-99"
    assert merged_rec.detected_at_utc == datetime(2026, 6, 1, 10, 0, tzinfo=UTC)
    assert meter_event_repo.records["out-restored-1"].status is MeterEventStatus.RESOLVED
    assert len(oms.published) == 1
    outages_wire = oms.published[0][2]["outages"]
    assert isinstance(outages_wire, list)
    assert len(outages_wire) == 1


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_handler_s05_propagates_trace_id_across_audit_links() -> None:
    """S-05: Header trace_id links RawEventAudit, MeterEvent, OMS, and TraceRecordLinks."""
    raw_audit = InMemoryRawEventAuditRepo()
    trace_links = InMemoryTraceRecordLinkRepo()
    meter_event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsTransport()
    handler = _build_stream_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(
            [make_meter_asset("M-TR-1", service_point_id="SP-TR-1")],
            topologies=[
                GridTopology.create(service_point_code="SP-TR-1", feeder_id="FDR-TRACE").unwrap()
            ],
        ),
        meter_event_repo=meter_event_repo,
        oms_transport=oms,
        raw_event_repo=raw_audit,
        trace_record_link_repo=trace_links,
    )
    propagated_trace = f"{TRACE_ID_PREFIX}_custom_storm_001"
    msgs = make_outage_messages(
        [
            (
                0,
                1,
                json.dumps(
                    {
                        "external_outage_id": "out-trace-1",
                        "meter_serial": "M-TR-1",
                        "hes_vendor": "landis_gyr",
                        "detected_at_utc": "2026-06-01T10:00:00+00:00",
                        "severity": "FEEDER",
                    }
                ).encode("utf-8"),
                "M-TR-1",
            )
        ],
        headers={"x-trace-id": propagated_trace},
    )

    disp = await handler.handle_batch(msgs)
    assert disp.default_verdict is ConsumerVerdict.ACK
    saved_audit = next(iter(raw_audit.by_id.values()))
    assert saved_audit.trace_id == propagated_trace
    assert saved_audit.source_system == "landis_gyr"
    assert saved_audit.status is RawEventStatus.NORMALIZED
    assert meter_event_repo.records["out-trace-1"].trace_id == propagated_trace
    assert oms.trace_ids == [propagated_trace]
    assert oms.correlation_ids == [None]
    assert trace_links.links[0].trace_id == propagated_trace
    assert trace_links.links[0].entity_key == EnergyEntity.METER_EVENT.explorer_key
    assert trace_links.links[0].display_key == "out-trace-1"
    assert trace_links.links[0].delivery_status == "DELIVERED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outage_stream_handler_keys_state_upgrades_distinctly() -> None:
    """Upgrading severity on an existing outage produces a distinct OMS idempotency key."""
    meter_event_repo = InMemoryMeterEventRepo()
    oms = FakeOmsTransport()
    handler = _build_stream_adapter(
        meter_asset_repo=InMemoryMeterAssetRepo(
            [make_meter_asset("M-UP-1", service_point_id="SP-UP-1")],
            topologies=[
                GridTopology.create(service_point_code="SP-UP-1", feeder_id="FDR-UP").unwrap()
            ],
        ),
        meter_event_repo=meter_event_repo,
        oms_transport=oms,
    )
    first = make_outage_messages(
        [
            (
                0,
                1,
                json.dumps(
                    {
                        "external_outage_id": "out-up-1",
                        "meter_serial": "M-UP-1",
                        "hes_vendor": "landis_gyr",
                        "detected_at_utc": "2026-06-01T10:00:00+00:00",
                        "severity": "SINGLE_METER",
                    }
                ).encode("utf-8"),
                "M-UP-1",
            )
        ]
    )
    upgraded = make_outage_messages(
        [
            (
                0,
                2,
                json.dumps(
                    {
                        "external_outage_id": "out-up-1",
                        "meter_serial": "M-UP-1",
                        "hes_vendor": "landis_gyr",
                        "detected_at_utc": "2026-06-01T10:00:00+00:00",
                        "severity": "FEEDER",
                    }
                ).encode("utf-8"),
                "M-UP-1",
            )
        ]
    )
    assert (await handler.handle_batch(first)).default_verdict is ConsumerVerdict.ACK
    assert (await handler.handle_batch(upgraded)).default_verdict is ConsumerVerdict.ACK
    assert len(oms.published) == 2
    assert oms.published[0][0] != oms.published[1][0]

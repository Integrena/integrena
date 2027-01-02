"""Narrow integration test verifying Root-1 InboundStreamBatchAdapter + OutageEscalationActivities."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from connectors.runtime.outbound import OutageAlertReceipt
from energy.domain.catalog import OUTAGE_TELEMETRY_TRIGGER_NAME
from energy.domain.models import (
    GridTopology,
    MeterAsset,
    MeterAssetVeeSnapshot,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterLifecycleStatus,
    MeterTopologySnapshot,
    UtilityTopic,
)
from energy.manifest import build_module
from energy.use_cases.outage_detection.activities import OutageEscalationActivities
from ingress import InboundPipelineRunner, InboundStreamBatchAdapter
from pubsub import InMemoryBatchConsumer, InMemoryEventBus, InMemoryMessagePublisher, PubSubEnvelope
from seedwork import DomainError, JsonDict, NotFoundError, OpsPage, Result
from temporal import StreamDispatchMode
from worker.ingress_runtime import build_platform_inbound_stream_triggers


class _MinimalMeterAssetRepo:
    def __init__(self, asset: MeterAsset, topology: GridTopology) -> None:
        self._asset = asset
        self._topology = topology

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None:
        return self._asset if meter_serial == self._asset.meter_serial else None

    async def get_current_by_serials(self, meter_serials: Sequence[str]) -> dict[str, MeterAsset]:
        return {s: self._asset for s in meter_serials if s == self._asset.meter_serial}

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
        _ = at_utc
        return self._asset if meter_serial == self._asset.meter_serial else None

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]:
        self._asset = asset
        return Result.ok(asset)

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]:
        _ = meter_serials
        return ()

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> dict[str, MeterTopologySnapshot]:
        found: dict[str, MeterTopologySnapshot] = {}
        for serial in meter_serials:
            if serial == self._asset.meter_serial:
                found[serial] = MeterTopologySnapshot(
                    meter_serial=serial,
                    service_point_code=self._asset.service_point_code,
                    feeder_id=self._topology.feeder_id,
                    transformer_id=self._topology.transformer_id,
                )
        return found

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> MeterAsset | None:
        if (
            self._asset.source_connection_id == connection_id
            and self._asset.external_entity_id == external_entity_id
        ):
            return self._asset
        return None

    async def list_by_group(self, group_id: str) -> Sequence[MeterAsset]:
        return (self._asset,) if self._asset.group_id == group_id else ()

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[MeterAsset]:
        _ = limit
        if self._asset.is_primary and (after_id is None or self._asset.id > after_id):
            return (self._asset,)
        return ()

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        _ = group_id, updated_at_utc
        return Result.ok(0)

    async def reassign_group(
        self,
        *,
        from_group_id: str,
        to_group_id: str,
        updated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        _ = from_group_id, to_group_id, updated_at_utc
        return Result.ok(0)


class _MinimalMeterEventRepo:
    def __init__(self) -> None:
        self.records: dict[str, MeterEvent] = {}

    async def get_by_external_id(self, external_event_id: str) -> MeterEvent | None:
        return self.records.get(external_event_id)

    async def list_meter_events(
        self,
        *,
        query: str | None = None,
        event_category: MeterEventCategory | None = None,
        severity: MeterEventSeverity | None = None,
        status: MeterEventStatus | None = None,
        hes_vendor: str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        meter_serial: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[MeterEvent]:
        _ = (
            query,
            event_category,
            severity,
            status,
            hes_vendor,
            feeder_id,
            transformer_id,
            meter_serial,
            from_utc,
            to_utc,
        )
        items = list(self.records.values())
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_open_event_meter_serials(
        self,
        meter_serials: Sequence[str],
        *,
        event_category: MeterEventCategory | None = None,
    ) -> frozenset[str]:
        targets = {s.strip() for s in meter_serials if s.strip()}
        return frozenset(
            rec.meter_serial
            for rec in self.records.values()
            if rec.meter_serial in targets
            and rec.status is not MeterEventStatus.RESOLVED
            and (event_category is None or rec.event_category is event_category)
        )

    async def bulk_upsert(
        self, records: Sequence[MeterEvent]
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        for rec in records:
            self.records[rec.external_event_id] = rec
        return Result.ok(tuple(records))

    async def claim_overdue_open_events(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        event_category: MeterEventCategory | None = None,
        limit: int = 500,
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        _ = (
            older_than_utc,
            escalation_workflow_id,
            now_utc,
            lease_expires_at_utc,
            event_category,
            limit,
        )
        return Result.ok(())

    async def confirm_escalated(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        _ = (event_ids, escalation_workflow_id, escalated_at_utc)
        return Result.ok(0)

    async def release_escalation_claim(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]:
        _ = (event_ids, escalation_workflow_id)
        return Result.ok(0)

    async def mark_resolved(
        self,
        *,
        external_event_id: str,
        resolved_at_utc: datetime,
    ) -> Result[MeterEvent, DomainError]:
        _ = resolved_at_utc
        rec = self.records.get(external_event_id)
        if rec is None:
            return Result.fail(NotFoundError(code="METER_EVENT_NOT_FOUND", message="missing"))
        return Result.ok(rec)


class _StubOmsTransport:
    def __init__(self) -> None:
        self.published: list[tuple[str, str, JsonDict]] = []

    @property
    def target_system(self) -> str:
        return "utility_oms"

    async def resolve_active_vendor(self) -> Result[str, DomainError]:
        return Result.ok("utility_oms")

    async def post_outage_payload(
        self,
        *,
        entity_type: str,
        entity_id: str,
        record_count: int,
        payload: JsonDict,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        _ = (entity_type, trace_id, correlation_id)
        self.published.append((idempotency_key, entity_id, payload))
        return Result.ok(
            OutageAlertReceipt(
                delivery_ledger_id=f"dlv-{idempotency_key[:8]}",
                idempotency_key=idempotency_key,
                external_ack_id=f"oms-{idempotency_key[:8]}",
                target_system="utility_oms",
                published_count=record_count,
            )
        )


@pytest.mark.asyncio
@pytest.mark.narrow_integration
async def test_stream_bridge_routes_valid_outages_dlqs_corrupt_messages() -> None:
    asset = MeterAsset.create(
        meter_serial="M-100",
        iana_timezone="America/Chicago",
        effective_from_utc=datetime(2026, 1, 1, tzinfo=UTC),
        service_point_code="SP-10",
        lifecycle_status=MeterLifecycleStatus.ENERGIZED,
    ).unwrap()
    topology = GridTopology.create(
        service_point_code="SP-10",
        feeder_id="FDR-ALPHA",
        transformer_id="TX-10",
    ).unwrap()
    meter_event_repo = _MinimalMeterEventRepo()
    oms = _StubOmsTransport()
    outage_acts = OutageEscalationActivities(
        meter_asset_repo=_MinimalMeterAssetRepo(asset, topology),
        meter_event_repo=meter_event_repo,
        oms_transport=oms,
    )
    handler = InboundStreamBatchAdapter(
        binding=outage_acts.build_inbound_binding(),
        pipeline=InboundPipelineRunner(
            raw_event_repo=None,
            delivery_ledger_repo=None,
            workflow_link_repo=None,
        ),
    )
    trigger_spec = next(
        t
        for t in build_platform_inbound_stream_triggers((build_module(),))
        if t.trigger_name == OUTAGE_TELEMETRY_TRIGGER_NAME
    )
    assert trigger_spec.dispatch_mode is StreamDispatchMode.DIRECT_INGEST
    assert trigger_spec.workflow_type_name is None

    bus = InMemoryEventBus(num_partitions=1)
    pub = InMemoryMessagePublisher(bus)
    valid_bytes = json.dumps(
        {
            "external_outage_id": "out-bridge-100",
            "meter_serial": "M-100",
            "hes_vendor": "landis_gyr",
            "detected_at_utc": "2026-06-01T10:00:00+00:00",
            "severity": "FEEDER",
        }
    ).encode("utf-8")
    await pub.publish_batch(
        f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        [
            PubSubEnvelope.create(
                event_type="outage.last_gasp", payload_bytes=valid_bytes, partition_key="M-100"
            ).unwrap(),
            PubSubEnvelope.create(
                event_type="outage.last_gasp", payload_bytes=b"{bad-json", partition_key="M-BAD"
            ).unwrap(),
        ],
    )

    consumer = InMemoryBatchConsumer(
        bus,
        source_uri=f"memory://{UtilityTopic.OUTAGES_REALTIME.value}",
        group_id=trigger_spec.consumer_group,
        handler=handler.handle_batch,
        dlq_publisher=pub,
    )
    await consumer.start()
    consumed = (await consumer.consume_once()).unwrap()

    assert consumed == 2
    assert "out-bridge-100" in meter_event_repo.records
    outages_wire = oms.published[0][2]["outages"]
    assert isinstance(outages_wire, list)
    assert isinstance(outages_wire[0], dict)
    assert outages_wire[0]["feederId"] == "FDR-ALPHA"
    assert len(bus.topic_messages(f"{UtilityTopic.OUTAGES_REALTIME.value}.dlq")) == 1

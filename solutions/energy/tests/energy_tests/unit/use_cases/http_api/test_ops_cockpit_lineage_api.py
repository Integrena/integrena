"""Delivery workflow-ID derivation tests for Energy Operations Cockpit."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus, DeliveryTransport
from energy.domain.catalog import ENERGY_DELIVERY_WORKFLOW_ID_RULES
from energy.domain.models import EnergyEntity
from http_api import RuleBasedDeliveryWorkflowIdResolver


@pytest.mark.unit
def test_escalation_delivery_workflow_id_preserves_workflow_id_directly() -> None:
    now = datetime.now(UTC)
    esc_dlv = DeliveryLedgerEntry(
        id="ig_dlv_esc_1",
        idempotency_key="oms:esc:wf-esc-1:feeder:FDR-1:abcd1234",
        target_system="oms",
        transport=DeliveryTransport.REST,
        entity_type=EnergyEntity.METER_EVENT_CLUSTER,
        entity_id="FDR-1",
        contains_pii=False,
        correlation_id="outage-escalation-sweep:2026-12-08T12:00:00+00:00",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="a" * 64,
        record_count=3,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
    )
    resolver = RuleBasedDeliveryWorkflowIdResolver(ENERGY_DELIVERY_WORKFLOW_ID_RULES)
    assert (
        resolver.derive_workflow_id(esc_dlv) == "outage-escalation-sweep:2026-12-08T12:00:00+00:00"
    )

    rt_dlv = DeliveryLedgerEntry(
        id="ig_dlv_rt_1",
        idempotency_key="oms:rt:feeder:FDR-1:abcd1234",
        target_system="oms",
        transport=DeliveryTransport.REST,
        entity_type=EnergyEntity.METER_EVENT_CLUSTER,
        entity_id="FDR-1",
        contains_pii=False,
        correlation_id="batchhash123",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="b" * 64,
        record_count=3,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
    )
    assert resolver.derive_workflow_id(rt_dlv) is None

    replay_dlv = DeliveryLedgerEntry(
        id="ig_dlv_replay_1",
        idempotency_key="oms:rt:feeder:FDR-1:replay123",
        target_system="oms",
        transport=DeliveryTransport.REST,
        entity_type=EnergyEntity.METER_EVENT_CLUSTER,
        entity_id="FDR-1",
        contains_pii=False,
        correlation_id="wf-replay-01J9TEST",
        status=DeliveryStatus.DELIVERED,
        attempt_count=1,
        payload_sha256="c" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
        delivered_at_utc=now,
    )
    assert resolver.derive_workflow_id(replay_dlv) == "wf-replay-01J9TEST"

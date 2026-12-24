"""Unit tests for EnergyDeliveryWorkflowIdResolver."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from delivery_ledger import DeliveryLedgerEntry, DeliveryStatus, DeliveryTransport
from energy.domain.catalog import ENERGY_DELIVERY_WORKFLOW_ID_RULES
from energy.domain.models import EnergyCanonicalEntityCode
from http_api import RuleBasedDeliveryWorkflowIdResolver


def _make_entry(
    *,
    entity_type: str,
    correlation_id: str | None,
    idempotency_key: str = "oms:rt:1",
) -> DeliveryLedgerEntry:
    now = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
    return DeliveryLedgerEntry(
        id="ig_dlv_001",
        idempotency_key=idempotency_key,
        target_system="utility_oms",
        transport=DeliveryTransport.REST,
        entity_type=entity_type,
        entity_id="ig_mev_001",
        contains_pii=False,
        correlation_id=correlation_id,
        status=DeliveryStatus.DELIVERED,
        payload_sha256="a" * 64,
        record_count=1,
        created_at_utc=now,
        updated_at_utc=now,
    )


@pytest.mark.unit
def test_delivery_resolver_wraps_realtime_outage_correlation_id() -> None:
    resolver = RuleBasedDeliveryWorkflowIdResolver(ENERGY_DELIVERY_WORKFLOW_ID_RULES)
    entry = _make_entry(
        entity_type=EnergyCanonicalEntityCode.METER_EVENT.value,
        correlation_id="batchhash123",
    )
    assert resolver.derive_workflow_id(entry) == "stream-outage_telemetry-batchhash123"


@pytest.mark.unit
def test_delivery_resolver_preserves_direct_workflow_id_prefixes() -> None:
    resolver = RuleBasedDeliveryWorkflowIdResolver(ENERGY_DELIVERY_WORKFLOW_ID_RULES)
    esc = _make_entry(
        entity_type=EnergyCanonicalEntityCode.METER_EVENT_CLUSTER.value,
        correlation_id="outage-escalation-sweep:2026-12-17T12:00:00+00:00",
        idempotency_key="oms:esc:FDR-1",
    )
    replay = _make_entry(
        entity_type=EnergyCanonicalEntityCode.METER_EVENT.value,
        correlation_id="wf-replay-01J9TEST",
    )
    assert resolver.derive_workflow_id(esc) == "outage-escalation-sweep:2026-12-17T12:00:00+00:00"
    assert resolver.derive_workflow_id(replay) == "wf-replay-01J9TEST"


@pytest.mark.unit
def test_delivery_resolver_returns_none_for_non_meter_event_sources() -> None:
    resolver = RuleBasedDeliveryWorkflowIdResolver(ENERGY_DELIVERY_WORKFLOW_ID_RULES)
    entry = _make_entry(
        entity_type=EnergyCanonicalEntityCode.BATCH.value,
        correlation_id="batchhash123",
    )
    assert resolver.derive_workflow_id(entry) is None

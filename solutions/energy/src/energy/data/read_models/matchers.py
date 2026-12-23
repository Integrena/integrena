"""Pure, DB-agnostic Energy delivery matchers for operational read models."""

from __future__ import annotations

from delivery_ledger import DeliveryLedgerEntry
from energy.domain.models import DeliverySourceRefType


def delivery_contains_meter_event(
    delivery: DeliveryLedgerEntry,
    *,
    event_id: str,
    external_event_id: str,
) -> bool:
    """Return True if a delivery ledger entry explicitly delivered this meter event (fail-closed)."""
    if delivery.source_ref_type == DeliverySourceRefType.METER_EVENT:
        return delivery.source_ref_id in (event_id, external_event_id)
    if delivery.source_ref_type != DeliverySourceRefType.METER_EVENT_CLUSTER:
        return False
    payload = delivery.request_payload_json
    if not isinstance(payload, dict):
        return False
    outages_list = payload.get("outages")
    if not isinstance(outages_list, list):
        return False
    for item in outages_list:
        if not isinstance(item, dict):
            continue
        if item.get("outageId") == event_id or item.get("externalOutageId") == external_event_id:
            return True
    return False


def delivery_contains_device_command(
    delivery: DeliveryLedgerEntry,
    *,
    command_id: str,
    external_command_id: str,
    hes_delivery_ledger_id: str | None,
    mdm_callback_delivery_id: str | None,
) -> bool:
    """Return True only if a delivery ledger entry explicitly targeted this meter command (fail-closed)."""
    if delivery.id in (hes_delivery_ledger_id, mdm_callback_delivery_id):
        return True
    payload = delivery.request_payload_json
    if not isinstance(payload, dict):
        return False
    if (
        payload.get("command_id") == command_id
        or payload.get("external_command_id") == external_command_id
    ):
        return True
    cmds_list = payload.get("commands")
    if isinstance(cmds_list, list):
        for item in cmds_list:
            if not isinstance(item, dict):
                continue
            if (
                item.get("command_id") == command_id
                or item.get("external_command_id") == external_command_id
            ):
                return True
    return False


__all__ = [
    "delivery_contains_device_command",
    "delivery_contains_meter_event",
]

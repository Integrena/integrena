"""Dirty/corrupt record builders injected when HealthProfile.DEGRADED simulates bad upstream rows."""

from __future__ import annotations

from seedwork import JsonDict


def build_malformed_record(entity_name: str, seq: int) -> JsonDict:
    """Synthesize a deliberately invalid record when HealthProfile.DEGRADED injects bad data."""
    if entity_name == "ServiceOrders":
        return {
            "external_order_id": f"CORRUPT-SO-{seq:05d}",
            "service_point_id": "",
            "order_type": "INVALID_ORDER_TYPE",
            "status": "RECEIVED",
        }
    if entity_name == "WorkOrders":
        return {
            "external_work_order_id": f"CORRUPT-WO-{seq:05d}",
            "service_point_id": "",
            "work_type": "UNKNOWN_WORK_TYPE",
            "status": "OPEN",
            "priority": -1,
        }
    if entity_name == "MeterAssets":
        return {
            "meter_serial": "",
            "service_point_code": "SP-UNKNOWN-999999",
            "iana_timezone": "Invalid/Timezone",
            "multiplier": -5.0,
            "lifecycle_status": "ENERGIZED",
        }
    return {"corrupt_record": True, "entity": entity_name, "seq": seq}


__all__ = ["build_malformed_record"]

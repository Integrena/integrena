"""Energy canonical-to-SAP IS-U OData payload mappers."""

from __future__ import annotations

from energy.domain.models import MeterAsset, MeterHesBinding, ServiceOrder, WorkOrder
from seedwork import JsonDict


def build_service_order_payload(order: ServiceOrder, *, installation_id: str | None) -> JsonDict:
    return {
        "CanonicalOrderId": order.id,
        "ExternalOrderId": order.external_order_id,
        "InstallationId": installation_id,
        "OrderType": order.order_type.value,
        "Status": order.status.value,
        "MeterSerial": order.meter_serial,
        "PremiseId": order.premise_id,
        "RequestedAtUtc": order.requested_at_utc.isoformat(),
    }


def build_work_order_payload(order: WorkOrder, *, installation_id: str | None) -> JsonDict:
    return {
        "CanonicalWorkOrderId": order.id,
        "ExternalWorkOrderId": order.external_work_order_id,
        "InstallationId": installation_id,
        "WorkType": order.work_type,
        "Status": order.status.value,
        "Priority": int(order.priority),
        "MeterSerial": order.meter_serial,
        "AssignedCrew": order.assigned_crew,
        "CreatedAtUtc": order.created_at_utc.isoformat(),
    }


def build_meter_asset_payload(
    asset: MeterAsset,
    *,
    installation_id: str | None,
    hes_binding: MeterHesBinding | None,
) -> JsonDict:
    payload: JsonDict = {
        "MeterSerial": asset.meter_serial,
        "InstallationId": installation_id,
        "Manufacturer": asset.manufacturer,
        "ModelCode": asset.model_code,
        "Multiplier": str(asset.multiplier),
        "RegisterDigits": asset.register_digits,
        "LifecycleStatus": asset.lifecycle_status.value,
        "EffectiveFromUtc": asset.effective_from_utc.isoformat(),
    }
    if hes_binding is not None:
        payload["HesVendor"] = hes_binding.hes_vendor
        payload["HesDeviceId"] = hes_binding.hes_device_id
    return payload


__all__ = [
    "build_meter_asset_payload",
    "build_service_order_payload",
    "build_work_order_payload",
]

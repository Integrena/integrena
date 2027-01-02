"""Pure multi-vendor Energy MeterEvent -> OMS outage JSON payload mappers (zero HTTP/I/O)."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Protocol

from energy.domain.models import EnergyEntity, MeterEvent, MeterEventCategory
from seedwork import DomainError, JsonDict, JsonValue, Result, ValidationError


class OmsPayloadMapper(Protocol):
    """Pure vendor-specific MeterEvent sequence -> (entity_type, entity_id, wire_payload) mapper."""

    def __call__(
        self,
        outages: Sequence[MeterEvent],
        *,
        cluster_ref_id: str | None = None,
    ) -> tuple[str, str, JsonDict]: ...


def validate_oms_outages_batch(outages: Sequence[MeterEvent]) -> DomainError | None:
    """Validate that an outage batch is non-empty and contains only OUTAGE meter events."""
    if not outages:
        return ValidationError(
            code="EMPTY_OUTAGE_BATCH",
            message="Cannot publish an empty outage tuple to OMS.",
            remediation_hint="Provide at least one MeterEvent.",
        )
    non_outage = next(
        (o for o in outages if o.event_category is not MeterEventCategory.OUTAGE),
        None,
    )
    if non_outage is not None:
        return ValidationError(
            code="NON_OUTAGE_METER_EVENT",
            message=(
                f"Refusing to publish non-outage MeterEvent '{non_outage.id}' "
                f"(category={non_outage.event_category.value}) to OMS outages endpoint."
            ),
            remediation_hint="Filter events to MeterEventCategory.OUTAGE before publishing to OMS.",
        )
    return None


def build_oms_outage_payload(
    outages: Sequence[MeterEvent],
    *,
    cluster_ref_id: str | None = None,
) -> tuple[str, str, JsonDict]:
    """Map canonical ``MeterEvent`` records into ``(entity_type, entity_id, payload)`` for Utility OMS."""
    if len(outages) == 1:
        entity_type = EnergyEntity.METER_EVENT.value
        entity_id = outages[0].id.strip()[:128]
    else:
        entity_type = EnergyEntity.METER_EVENT_CLUSTER.value
        cleaned_cluster = cluster_ref_id.strip() if cluster_ref_id else ""
        if cleaned_cluster:
            entity_id = cleaned_cluster[:128]
        else:
            member_digest = hashlib.sha256(
                ",".join(sorted(o.id for o in outages)).encode("utf-8")
            ).hexdigest()[:12]
            first_feeder = outages[0].feeder_id.strip() if outages[0].feeder_id else ""
            prefix = (first_feeder or outages[0].id.strip())[:96]
            entity_id = f"cluster:{prefix}:{len(outages)}:{member_digest}"[:128]

    events_list: list[JsonValue] = [
        {
            "outageId": o.id,
            "externalOutageId": o.external_event_id,
            "meterSerial": o.meter_serial,
            "eventCategory": o.event_category.value,
            "eventTypeCode": o.event_type_code,
            "servicePointId": o.service_point_id,
            "transformerId": o.transformer_id,
            "feederId": o.feeder_id,
            "hesVendor": o.hes_vendor,
            "severity": o.severity.value,
            "status": o.status.value,
            "detectedAtUtc": o.detected_at_utc.isoformat(),
        }
        for o in outages
    ]
    payload: JsonDict = {
        "clusterRefId": entity_id if len(outages) > 1 else None,
        "count": len(outages),
        "outages": events_list,
    }
    return entity_type, entity_id, payload


OMS_PAYLOAD_MAPPERS: Mapping[str, OmsPayloadMapper] = MappingProxyType(
    {
        "utility_oms": build_oms_outage_payload,
        "oms": build_oms_outage_payload,
        "oms_core": build_oms_outage_payload,
    }
)


def resolve_oms_payload_mapper(
    vendor: str,
    *,
    registry: Mapping[str, OmsPayloadMapper] = OMS_PAYLOAD_MAPPERS,
) -> Result[OmsPayloadMapper, ValidationError]:
    """Open-Closed lookup of the pure Energy -> OMS payload mapper for an active OMS vendor."""
    normalized = vendor.strip().lower()
    mapper = registry.get(normalized)
    if mapper is None:
        supported = ", ".join(sorted(registry.keys()))
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_OMS_VENDOR",
                message=f"No OMS outage payload mapper registered for vendor '{vendor}'.",
                remediation_hint=f"Register a mapper in energy.mappers.oms or use one of: {supported}.",
            )
        )
    return Result.ok(mapper)


__all__ = [
    "OMS_PAYLOAD_MAPPERS",
    "OmsPayloadMapper",
    "build_oms_outage_payload",
    "resolve_oms_payload_mapper",
    "validate_oms_outages_batch",
]

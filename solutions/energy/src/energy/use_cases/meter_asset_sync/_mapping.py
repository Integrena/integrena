"""Pure MeterAsset SCD-2 payload parsing, domain mapping, and SyncableEntityRecord projection."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal, InvalidOperation
from types import MappingProxyType

from energy.domain.models import (
    EnergyEntity,
    EntityRecordLifecycleState,
    MeterAsset,
    MeterLifecycleStatus,
)
from entity_map.domain import GemOperation
from entity_sync import ParentEntityRef, SyncableEntityRecord
from seedwork import (
    DomainError,
    JsonDict,
    JsonValue,
    Result,
    ValidationError,
    optional_non_empty_str,
)

ALL_METER_ASSET_SYNC_FIELDS: tuple[str, ...] = (
    "meter_serial",
    "service_point_code",
    "manufacturer",
    "model_code",
    "iana_timezone",
    "multiplier",
    "register_digits",
    "is_solar_bidirectional",
    "has_disconnect_relay",
    "lifecycle_status",
)

METER_ASSET_OUTBOUND_ENDPOINTS: Mapping[str, str] = MappingProxyType(
    {
        "sap_isu": "/api/v1/meters",
        "oracle_mdm": "/api/v1/meters",
        "oms": "/api/v1/meters",
    }
)

_DEFAULT_TIMEZONE = "UTC"


def parse_multiplier(raw: JsonValue) -> Result[Decimal, DomainError]:
    if raw is None or raw == "":
        return Result.ok(Decimal("1"))
    if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
        return Result.fail(
            ValidationError(
                code="INVALID_MULTIPLIER", message="multiplier must be a positive number."
            )
        )
    try:
        return Result.ok(Decimal(str(raw)))
    except InvalidOperation:
        return Result.fail(
            ValidationError(code="INVALID_MULTIPLIER", message="multiplier is not a valid decimal.")
        )


def parse_register_digits(raw: JsonValue) -> int:
    if isinstance(raw, int) and not isinstance(raw, bool) and raw >= 4:
        return raw
    if isinstance(raw, str) and raw.strip().isdigit() and int(raw.strip()) >= 4:
        return int(raw.strip())
    return 5


def parse_meter_lifecycle(raw: JsonValue, *, op: GemOperation) -> MeterLifecycleStatus:
    if op is GemOperation.DELETE:
        return MeterLifecycleStatus.RETIRED
    clean = optional_non_empty_str(raw)
    try:
        return (
            MeterLifecycleStatus(clean.upper())
            if clean is not None
            else MeterLifecycleStatus.ENERGIZED
        )
    except ValueError:
        return MeterLifecycleStatus.ENERGIZED


def extract_meter_parent_ref(payload: JsonDict) -> ParentEntityRef | None:
    sp_code = optional_non_empty_str(payload.get("service_point_code"))
    return (
        ParentEntityRef(
            entity_type=EnergyEntity.SERVICE_POINT.value,
            natural_key=sp_code,
            target_field_name="service_point_external_id",
            display_label="Service Point",
        )
        if sp_code is not None
        else None
    )


def meter_asset_to_sync_record(asset: MeterAsset) -> SyncableEntityRecord:
    fields = asset.to_sync_field_map()
    return SyncableEntityRecord(
        id=asset.id,
        entity_type=EnergyEntity.METER_ASSET.value,
        natural_key=asset.meter_serial,
        lifecycle_status=asset.lifecycle_status.value,
        record_lifecycle_state=asset.record_lifecycle_state.value,
        sync_fields=fields,
        group_id=asset.group_id,
        source_connection_id=asset.source_connection_id,
        external_entity_id=asset.external_entity_id,
        is_primary=asset.is_primary,
        updated_at_utc=asset.updated_at_utc,
        parent_ref=extract_meter_parent_ref(fields),
    )


def build_meter_asset(
    *,
    meter_serial: str,
    fields: JsonDict,
    operation: GemOperation,
    effective_from_utc: datetime,
    group_id: str,
    connection_id: str,
    external_entity_id: str,
    is_primary: bool,
    source_event_id: str | None,
    now_utc: datetime,
) -> Result[MeterAsset, DomainError]:
    mult_res = parse_multiplier(fields.get("multiplier"))
    if mult_res.is_err:
        return Result.fail(mult_res.unwrap_err())
    rec_state = (
        EntityRecordLifecycleState.DELETED
        if operation is GemOperation.DELETE
        else EntityRecordLifecycleState.ACTIVE
    )
    return MeterAsset.create(
        meter_serial=meter_serial,
        iana_timezone=optional_non_empty_str(fields.get("iana_timezone")) or _DEFAULT_TIMEZONE,
        effective_from_utc=effective_from_utc,
        service_point_code=optional_non_empty_str(fields.get("service_point_code")),
        manufacturer=optional_non_empty_str(fields.get("manufacturer")),
        model_code=optional_non_empty_str(fields.get("model_code")),
        multiplier=mult_res.unwrap(),
        register_digits=parse_register_digits(fields.get("register_digits")),
        is_solar_bidirectional=bool(fields.get("is_solar_bidirectional", False)),
        has_disconnect_relay=bool(fields.get("has_disconnect_relay", True)),
        lifecycle_status=parse_meter_lifecycle(
            fields.get("lifecycle_status") or fields.get("status"), op=operation
        ),
        group_id=group_id,
        external_entity_id=external_entity_id,
        is_primary=is_primary,
        record_lifecycle_state=rec_state,
        source_connection_id=connection_id,
        source_event_id=source_event_id,
        updated_at_utc=now_utc,
    )

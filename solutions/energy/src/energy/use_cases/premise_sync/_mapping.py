"""Pure Premise payload parsing, domain mapping, and SyncableEntityRecord projection."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal, InvalidOperation
from types import MappingProxyType

from energy.domain.models import (
    EnergyEntity,
    EntityRecordLifecycleState,
    Premise,
    PremiseType,
)
from entity_map import GemOperation
from entity_sync import SyncableEntityRecord
from seedwork import (
    DomainError,
    JsonDict,
    JsonValue,
    Result,
    ValidationError,
    optional_non_empty_str,
)

ALL_PREMISE_SYNC_FIELDS: tuple[str, ...] = (
    "premise_code",
    "street_address",
    "city",
    "state_region",
    "postal_code",
    "country_code",
    "premise_type",
    "latitude",
    "longitude",
)

PREMISE_OUTBOUND_ENDPOINTS: Mapping[str, str] = MappingProxyType(
    {
        "sap_isu": "/api/v1/premises",
        "oracle_mdm": "/api/v1/premises",
        "oms": "/api/v1/premises",
        "esri": "/api/v1/premises",
    }
)


def parse_optional_decimal(
    raw: JsonValue, *, field_name: str
) -> Result[Decimal | None, DomainError]:
    if raw is None or raw == "":
        return Result.ok(None)
    if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
        return Result.fail(
            ValidationError(
                code="INVALID_COORDINATES",
                message=f"{field_name} must be numeric.",
                remediation_hint=f"Provide a valid decimal coordinate for {field_name}.",
            )
        )
    try:
        return Result.ok(Decimal(str(raw)))
    except InvalidOperation:
        return Result.fail(
            ValidationError(
                code="INVALID_COORDINATES",
                message=f"{field_name} is not a valid decimal.",
                remediation_hint=f"Provide a valid decimal coordinate for {field_name}.",
            )
        )


def parse_premise_type(raw: JsonValue) -> PremiseType | None:
    clean = optional_non_empty_str(raw)
    if clean is None:
        return None
    try:
        return PremiseType(clean.upper())
    except ValueError:
        return None


def premise_to_sync_record(premise: Premise) -> SyncableEntityRecord:
    return SyncableEntityRecord(
        id=premise.id,
        entity_type=EnergyEntity.PREMISE.value,
        natural_key=premise.premise_code,
        lifecycle_status=premise.record_lifecycle_state.value,
        record_lifecycle_state=premise.record_lifecycle_state.value,
        sync_fields=premise.to_sync_field_map(),
        group_id=premise.group_id,
        source_connection_id=premise.source_connection_id,
        external_entity_id=premise.external_entity_id,
        is_primary=premise.is_primary,
        updated_at_utc=premise.updated_at_utc,
    )


def build_premise(
    *,
    premise_code: str,
    fields: JsonDict,
    operation: GemOperation,
    group_id: str,
    connection_id: str,
    external_entity_id: str,
    is_primary: bool,
    source_event_id: str | None,
    existing_id: str | None,
    now_utc: datetime | None,
) -> Result[Premise, DomainError]:
    lat_res = parse_optional_decimal(fields.get("latitude"), field_name="latitude")
    if lat_res.is_err:
        return Result.fail(lat_res.unwrap_err())
    lon_res = parse_optional_decimal(fields.get("longitude"), field_name="longitude")
    if lon_res.is_err:
        return Result.fail(lon_res.unwrap_err())
    rec_state = (
        EntityRecordLifecycleState.DELETED
        if operation is GemOperation.DELETE
        else EntityRecordLifecycleState.ACTIVE
    )
    return Premise.create(
        premise_id=existing_id,
        premise_code=premise_code,
        street_address=optional_non_empty_str(fields.get("street_address")),
        city=optional_non_empty_str(fields.get("city")),
        state_region=optional_non_empty_str(fields.get("state_region")),
        postal_code=optional_non_empty_str(fields.get("postal_code")),
        country_code=optional_non_empty_str(fields.get("country_code")) or "US",
        premise_type=parse_premise_type(fields.get("premise_type")),
        latitude=lat_res.unwrap(),
        longitude=lon_res.unwrap(),
        group_id=group_id,
        external_entity_id=external_entity_id,
        is_primary=is_primary,
        record_lifecycle_state=rec_state,
        source_connection_id=connection_id,
        source_event_id=source_event_id,
        updated_at_utc=now_utc,
    )

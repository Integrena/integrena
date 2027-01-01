"""Premise 2-way CRUD entity sync mapping and declarative adapter (API-safe, PII-protected)."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal, InvalidOperation
from types import MappingProxyType

from database import SessionProviderPort
from energy.data.repositories import DatabaseProviderPremiseRepository
from energy.domain.models import (
    EnergyEntity,
    EntityRecordLifecycleState,
    Premise,
    PremiseRepositoryPort,
    PremiseType,
)
from entity_map import GemOperation
from entity_sync import (
    EntityAppRowDto,
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    PiiMaskers,
    RepositorySyncAdapter,
    SyncableEntityRecord,
)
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


def _serialize_premise_row(
    record: SyncableEntityRecord, masked: bool, maskers: PiiMaskers | None
) -> EntityAppRowDto:
    f = record.sync_fields
    raw_addr = optional_non_empty_str(f.get("street_address"))
    raw_lat = None if f.get("latitude") is None else str(f.get("latitude"))
    raw_lon = None if f.get("longitude") is None else str(f.get("longitude"))
    if masked:
        addr_val = maskers.mask_address(raw_addr) if maskers else ("***" if raw_addr else None)
        lat_val = "***" if raw_lat else None
        lon_val = "***" if raw_lon else None
    else:
        addr_val, lat_val, lon_val = raw_addr, raw_lat, raw_lon
    fields: dict[str, str | None] = {
        "premise_code": record.natural_key,
        "street_address": addr_val,
        "city": optional_non_empty_str(f.get("city")),
        "state_region": optional_non_empty_str(f.get("state_region")),
        "postal_code": optional_non_empty_str(f.get("postal_code")),
        "country_code": optional_non_empty_str(f.get("country_code")),
        "premise_type": optional_non_empty_str(f.get("premise_type")),
        "latitude": lat_val,
        "longitude": lon_val,
    }
    return EntityAppRowDto.from_record(record, fields)


class PremiseSyncAdapter(RepositorySyncAdapter[Premise]):
    """Declarative Premise adapter backed by Root-1 RepositorySyncAdapter."""

    def __init__(self, premise_repo: PremiseRepositoryPort) -> None:
        async def _find_group_id(natural_key: str) -> str | None:
            existing = await premise_repo.get_by_code(natural_key)
            return existing.group_id if existing is not None else None

        def _build_in(
            cmd: EntityCrudInboundCommand,
            group_id: str,
            now_utc: datetime | None,
            existing_id: str | None,
        ) -> Result[Premise, DomainError]:
            return build_premise(
                premise_code=cmd.natural_key,
                fields=cmd.payload,
                operation=cmd.operation,
                group_id=group_id,
                connection_id=cmd.connection_id,
                external_entity_id=cmd.external_id,
                is_primary=cmd.is_primary,
                source_event_id=cmd.source_event_id,
                existing_id=existing_id,
                now_utc=now_utc,
            )

        def _build_out(
            intent: EntitySyncOutboundIntent,
            target_external_id: str,
            existing_id: str | None,
            now_utc: datetime,
        ) -> Result[Premise, DomainError]:
            return build_premise(
                premise_code=(
                    optional_non_empty_str(intent.canonical_fields.get("premise_code"))
                    or intent.natural_key
                ),
                fields=intent.canonical_fields,
                operation=intent.operation,
                group_id=intent.group_id,
                connection_id=intent.target_connection_id,
                external_entity_id=target_external_id,
                is_primary=False,
                source_event_id=intent.intent_id,
                existing_id=existing_id,
                now_utc=now_utc,
            )

        super().__init__(
            entity_type=EnergyEntity.PREMISE.value,
            natural_key_field="premise_code",
            all_sync_fields=ALL_PREMISE_SYNC_FIELDS,
            outbound_endpoints=PREMISE_OUTBOUND_ENDPOINTS,
            repo=premise_repo,
            find_group_id=_find_group_id,
            to_record=premise_to_sync_record,
            to_sync_fields=Premise.to_sync_field_map,
            build_inbound=_build_in,
            build_outbound=_build_out,
            persist=premise_repo.upsert,
            contains_pii=True,
            serialize_row_fn=_serialize_premise_row,
        )


def build_premise_sync_adapter(db_provider: SessionProviderPort) -> PremiseSyncAdapter:
    """Declarative syncable_entity_factory for Energy Premise 2-way CRUD sync."""
    return PremiseSyncAdapter(DatabaseProviderPremiseRepository(db_provider))


__all__ = [
    "ALL_PREMISE_SYNC_FIELDS",
    "PREMISE_OUTBOUND_ENDPOINTS",
    "PremiseSyncAdapter",
    "build_premise",
    "build_premise_sync_adapter",
    "premise_to_sync_record",
]

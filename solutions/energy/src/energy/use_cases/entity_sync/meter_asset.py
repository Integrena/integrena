"""MeterAsset SCD Type-2 2-way CRUD entity sync mapping and declarative adapter (API-safe)."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from types import MappingProxyType

from database import SessionProviderPort
from energy.data.repositories import DatabaseProviderMeterAssetRepository
from energy.domain.models import (
    EnergyEntity,
    EntityRecordLifecycleState,
    MeterAsset,
    MeterAssetRepositoryPort,
    MeterLifecycleStatus,
)
from entity_map.domain import GemOperation
from entity_sync import (
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    ParentEntityRef,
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


class MeterAssetSyncAdapter(RepositorySyncAdapter[MeterAsset]):
    """Declarative SCD Type-2 MeterAsset adapter backed by Root-1 RepositorySyncAdapter."""

    def __init__(self, meter_repo: MeterAssetRepositoryPort) -> None:
        async def _find_group_id(natural_key: str) -> str | None:
            existing = await meter_repo.get_current_by_serial(natural_key)
            return existing.group_id if existing is not None else None

        async def _next_effective_from(
            *, connection_id: str, external_id: str, candidate: datetime
        ) -> datetime:
            utc_cand = candidate.astimezone(UTC)
            existing = await meter_repo.get_by_connection_external(
                connection_id=connection_id, external_entity_id=external_id
            )
            if existing is not None and utc_cand <= existing.effective_from_utc:
                return existing.effective_from_utc + timedelta(microseconds=1)
            return utc_cand

        async def _upsert_version(
            *,
            meter_serial: str,
            fields: JsonDict,
            operation: GemOperation,
            candidate_ts: datetime,
            group_id: str,
            connection_id: str,
            external_entity_id: str,
            is_primary: bool,
            source_event_id: str | None,
            now_utc: datetime,
        ) -> Result[SyncableEntityRecord, DomainError]:
            eff_from = await _next_effective_from(
                connection_id=connection_id, external_id=external_entity_id, candidate=candidate_ts
            )
            built = build_meter_asset(
                meter_serial=meter_serial,
                fields=fields,
                operation=operation,
                effective_from_utc=eff_from,
                group_id=group_id,
                connection_id=connection_id,
                external_entity_id=external_entity_id,
                is_primary=is_primary,
                source_event_id=source_event_id,
                now_utc=now_utc,
            )
            if built.is_err:
                return Result.fail(built.unwrap_err())
            saved = await meter_repo.upsert_scd2(built.unwrap())
            return (
                Result.ok(meter_asset_to_sync_record(saved.unwrap()))
                if saved.is_ok
                else Result.fail(saved.unwrap_err())
            )

        def _build_preview(
            cmd: EntityCrudInboundCommand,
            group_id: str,
            now_utc: datetime | None,
            existing_id: str | None,
        ) -> Result[MeterAsset, DomainError]:
            _ = existing_id
            ts = now_utc or cmd.source_updated_at_utc
            return build_meter_asset(
                meter_serial=cmd.natural_key,
                fields=cmd.payload,
                operation=cmd.operation,
                effective_from_utc=cmd.source_updated_at_utc,
                group_id=group_id,
                connection_id=cmd.connection_id,
                external_entity_id=cmd.external_id,
                is_primary=cmd.is_primary,
                source_event_id=cmd.source_event_id,
                now_utc=ts,
            )

        async def _upsert_in(
            cmd: EntityCrudInboundCommand,
            group_id: str,
            now_utc: datetime,
            existing_id: str | None,
        ) -> Result[SyncableEntityRecord, DomainError]:
            _ = existing_id
            return await _upsert_version(
                meter_serial=cmd.natural_key,
                fields=cmd.payload,
                operation=cmd.operation,
                candidate_ts=cmd.source_updated_at_utc,
                group_id=group_id,
                connection_id=cmd.connection_id,
                external_entity_id=cmd.external_id,
                is_primary=cmd.is_primary,
                source_event_id=cmd.source_event_id,
                now_utc=now_utc,
            )

        async def _upsert_out(
            intent: EntitySyncOutboundIntent,
            target_external_id: str,
            existing_id: str | None,
            now_utc: datetime,
        ) -> Result[SyncableEntityRecord, DomainError]:
            _ = existing_id
            res = await _upsert_version(
                meter_serial=(
                    optional_non_empty_str(intent.canonical_fields.get("meter_serial"))
                    or intent.natural_key
                ),
                fields=intent.canonical_fields,
                operation=intent.operation,
                candidate_ts=now_utc,
                group_id=intent.group_id,
                connection_id=intent.target_connection_id,
                external_entity_id=target_external_id,
                is_primary=False,
                source_event_id=intent.intent_id,
                now_utc=now_utc,
            )
            if res.is_ok and intent.operation is GemOperation.DELETE:
                tomb_res = await meter_repo.tombstone_by_group(
                    group_id=intent.group_id, updated_at_utc=now_utc
                )
                if tomb_res.is_err:
                    return Result.fail(tomb_res.unwrap_err())
            return res

        super().__init__(
            entity_type=EnergyEntity.METER_ASSET.value,
            natural_key_field="meter_serial",
            all_sync_fields=ALL_METER_ASSET_SYNC_FIELDS,
            outbound_endpoints=METER_ASSET_OUTBOUND_ENDPOINTS,
            repo=meter_repo,
            find_group_id=_find_group_id,
            to_record=meter_asset_to_sync_record,
            to_sync_fields=MeterAsset.to_sync_field_map,
            build_inbound=_build_preview,
            upsert_inbound_override=_upsert_in,
            upsert_outbound_override=_upsert_out,
            extract_parent_ref_fn=extract_meter_parent_ref,
        )


def build_meter_asset_sync_adapter(db_provider: SessionProviderPort) -> MeterAssetSyncAdapter:
    """Declarative syncable_entity_factory for Energy MeterAsset SCD-2 2-way sync."""
    return MeterAssetSyncAdapter(DatabaseProviderMeterAssetRepository(db_provider))


__all__ = [
    "ALL_METER_ASSET_SYNC_FIELDS",
    "METER_ASSET_OUTBOUND_ENDPOINTS",
    "MeterAssetSyncAdapter",
    "build_meter_asset",
    "build_meter_asset_sync_adapter",
    "extract_meter_parent_ref",
    "meter_asset_to_sync_record",
]

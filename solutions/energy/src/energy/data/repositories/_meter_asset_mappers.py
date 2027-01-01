"""Explicit ORM <-> domain mappers and query builders for SCD Type-2 MeterAsset rows."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from sqlalchemy import Select, and_, or_, select

from energy.data.tables import (
    GridTopologyRecord,
    MeterAssetRecord,
    ServicePointRecord,
)
from energy.domain.models import (
    EntityRecordLifecycleState,
    MeterAsset,
    MeterLifecycleStatus,
)
from seedwork import DomainError, ValidationError


def meter_asset_to_domain(record: MeterAssetRecord) -> MeterAsset:
    """Explicit dot-notation mapper from ORM MeterAssetRecord to pure MeterAsset."""
    return MeterAsset(
        id=record.id,
        meter_serial=record.meter_serial,
        iana_timezone=record.iana_timezone,
        effective_from_utc=record.effective_from_utc,
        effective_to_utc=record.effective_to_utc,
        is_current=record.is_current,
        service_point_code=record.service_point_code,
        manufacturer=record.manufacturer,
        model_code=record.model_code,
        multiplier=record.multiplier,
        register_digits=record.register_digits,
        is_solar_bidirectional=record.is_solar_bidirectional,
        has_disconnect_relay=record.has_disconnect_relay,
        lifecycle_status=MeterLifecycleStatus(record.lifecycle_status),
        group_id=record.group_id,
        external_entity_id=record.external_entity_id,
        is_primary=record.is_primary,
        record_lifecycle_state=EntityRecordLifecycleState(record.record_lifecycle_state),
        source_connection_id=record.source_connection_id,
        source_event_id=record.source_event_id,
        updated_at_utc=record.updated_at_utc,
    )


def meter_asset_to_record(asset: MeterAsset) -> MeterAssetRecord:
    """Explicit dot-notation mapper from pure MeterAsset to ORM MeterAssetRecord."""
    record = MeterAssetRecord(
        id=asset.id,
        meter_serial=asset.meter_serial,
        group_id=asset.group_id,
        external_entity_id=asset.external_entity_id,
        is_primary=asset.is_primary,
        service_point_code=asset.service_point_code,
        manufacturer=asset.manufacturer,
        model_code=asset.model_code,
        iana_timezone=asset.iana_timezone,
        multiplier=asset.multiplier,
        register_digits=asset.register_digits,
        is_solar_bidirectional=asset.is_solar_bidirectional,
        has_disconnect_relay=asset.has_disconnect_relay,
        lifecycle_status=asset.lifecycle_status.value,
        record_lifecycle_state=asset.record_lifecycle_state.value,
        effective_from_utc=asset.effective_from_utc,
        effective_to_utc=asset.effective_to_utc,
        is_current=asset.is_current,
        source_connection_id=asset.source_connection_id,
        source_event_id=asset.source_event_id,
    )
    if asset.updated_at_utc is not None:
        record.updated_at_utc = asset.updated_at_utc
    return record


def build_current_meter_stmt(meter_serial: str) -> Select[MeterAssetRecord]:
    return (
        select(MeterAssetRecord)
        .where(
            MeterAssetRecord.meter_serial == meter_serial,
            MeterAssetRecord.is_current.is_(True),
        )
        .order_by(MeterAssetRecord.is_primary.desc(), MeterAssetRecord.effective_from_utc.desc())
        .limit(1)
    )


def build_lock_current_meter_stmt(asset: MeterAsset) -> Select[MeterAssetRecord]:
    if asset.source_connection_id and asset.external_entity_id:
        return (
            select(MeterAssetRecord)
            .where(
                MeterAssetRecord.source_connection_id == asset.source_connection_id,
                MeterAssetRecord.external_entity_id == asset.external_entity_id,
                MeterAssetRecord.is_current.is_(True),
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    return (
        select(MeterAssetRecord)
        .where(
            MeterAssetRecord.meter_serial == asset.meter_serial,
            MeterAssetRecord.is_current.is_(True),
            MeterAssetRecord.is_primary.is_(True),
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def build_effective_at_meter_stmt(meter_serial: str, at_utc: datetime) -> Select[MeterAssetRecord]:
    return (
        select(MeterAssetRecord)
        .where(
            MeterAssetRecord.meter_serial == meter_serial,
            MeterAssetRecord.effective_from_utc <= at_utc,
            or_(
                MeterAssetRecord.effective_to_utc.is_(None),
                MeterAssetRecord.effective_to_utc > at_utc,
            ),
        )
        .order_by(MeterAssetRecord.is_primary.desc(), MeterAssetRecord.effective_from_utc.desc())
        .limit(1)
    )


def validate_scd2_transition(
    existing: MeterAssetRecord, incoming: MeterAsset
) -> DomainError | None:
    if incoming.effective_from_utc <= existing.effective_from_utc:
        return ValidationError(
            code="INVALID_SCD2_TRANSITION",
            message=(
                f"New effective_from_utc ({incoming.effective_from_utc.isoformat()}) "
                f"must be after existing active version ({existing.effective_from_utc.isoformat()})."
            ),
            remediation_hint="Ensure meter swap events carry strictly increasing UTC effective timestamps.",
        )
    return None


def build_vee_snapshots_stmt(
    chunk: Sequence[str],
) -> Select[MeterAssetRecord, str | None, str | None, str | None]:
    """Join SCD-2 meter versions strictly to ACTIVE primary ServicePoint & GridTopology rows."""
    active = EntityRecordLifecycleState.ACTIVE.value
    return (
        select(
            MeterAssetRecord,
            ServicePointRecord.premise_code,
            GridTopologyRecord.feeder_id,
            GridTopologyRecord.transformer_id,
        )
        .outerjoin(
            ServicePointRecord,
            and_(
                ServicePointRecord.service_point_code == MeterAssetRecord.service_point_code,
                ServicePointRecord.is_primary.is_(True),
                ServicePointRecord.record_lifecycle_state == active,
            ),
        )
        .outerjoin(
            GridTopologyRecord,
            and_(
                GridTopologyRecord.service_point_code == MeterAssetRecord.service_point_code,
                GridTopologyRecord.is_primary.is_(True),
                GridTopologyRecord.record_lifecycle_state == active,
            ),
        )
        .where(
            MeterAssetRecord.meter_serial.in_(chunk),
            MeterAssetRecord.is_primary.is_(True),
            MeterAssetRecord.record_lifecycle_state == active,
        )
        .order_by(MeterAssetRecord.meter_serial, MeterAssetRecord.effective_from_utc)
    )


def build_current_topology_stmt(
    chunk: Sequence[str],
) -> Select[str, str | None, str | None, str | None]:
    """Join current meter rows strictly to ACTIVE primary GridTopology rows (no Cartesian fans)."""
    active = EntityRecordLifecycleState.ACTIVE.value
    return (
        select(
            MeterAssetRecord.meter_serial,
            MeterAssetRecord.service_point_code,
            GridTopologyRecord.feeder_id,
            GridTopologyRecord.transformer_id,
        )
        .outerjoin(
            GridTopologyRecord,
            and_(
                GridTopologyRecord.service_point_code == MeterAssetRecord.service_point_code,
                GridTopologyRecord.is_primary.is_(True),
                GridTopologyRecord.record_lifecycle_state == active,
            ),
        )
        .where(
            MeterAssetRecord.meter_serial.in_(chunk),
            MeterAssetRecord.is_current.is_(True),
            MeterAssetRecord.record_lifecycle_state == active,
        )
        .order_by(
            MeterAssetRecord.is_primary.desc(),
            MeterAssetRecord.effective_from_utc.desc(),
        )
    )


__all__ = [
    "build_current_meter_stmt",
    "build_current_topology_stmt",
    "build_effective_at_meter_stmt",
    "build_lock_current_meter_stmt",
    "build_vee_snapshots_stmt",
    "meter_asset_to_domain",
    "meter_asset_to_record",
    "validate_scd2_transition",
]

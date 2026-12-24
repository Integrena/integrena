"""Declarative Energy referential-integrity OrphanCheckRule definitions."""

from __future__ import annotations

from enum import StrEnum

from energy.domain.models import (
    EnergyEntity,
    MeterLifecycleStatus,
)
from runtime.entity_specs import OrphanCheckRule, OrphanFilterPredicate


class EnergyOrphanCheckKey(StrEnum):
    """Referential-integrity check identifiers declared on Energy orphan rules."""

    METER_ASSETS_MISSING_SERVICE_POINT = "meter_assets_missing_service_point"
    METER_ASSETS_MISSING_HES_BINDING = "meter_assets_missing_hes_binding"
    SERVICE_POINTS_MISSING_PREMISE = "service_points_missing_premise"
    SERVICE_POINTS_MISSING_CONSUMER = "service_points_missing_consumer"
    GRID_TOPOLOGY_MISSING_SERVICE_POINT = "grid_topology_missing_service_point"


_ACTIVE_HES_REQUIRED_STATUSES: tuple[str, ...] = (
    MeterLifecycleStatus.INSTALLED.value,
    MeterLifecycleStatus.ENERGIZED.value,
    MeterLifecycleStatus.DISCONNECTED.value,
)

ENERGY_ORPHAN_CHECK_RULES: tuple[OrphanCheckRule, ...] = (
    OrphanCheckRule(
        check_key=EnergyOrphanCheckKey.METER_ASSETS_MISSING_SERVICE_POINT.value,
        label="Meter Assets referencing un-synced Service Points",
        source_entity_key=EnergyEntity.METER_ASSET.explorer_key,
        target_entity_key=EnergyEntity.SERVICE_POINT.explorer_key,
        source_table=EnergyEntity.METER_ASSET.explorer_key,
        source_key_column="meter_serial",
        source_fk_column="service_point_code",
        target_table=EnergyEntity.SERVICE_POINT.explorer_key,
        target_key_column="service_point_code",
        source_predicates=(
            OrphanFilterPredicate("is_current", equals=True),
            OrphanFilterPredicate("service_point_code", is_not_null=True),
        ),
    ),
    OrphanCheckRule(
        check_key=EnergyOrphanCheckKey.METER_ASSETS_MISSING_HES_BINDING.value,
        label="Active Meter Assets without a Head-End System routing binding",
        source_entity_key=EnergyEntity.METER_ASSET.explorer_key,
        target_entity_key=EnergyEntity.METER_HES_BINDING.explorer_key,
        source_table=EnergyEntity.METER_ASSET.explorer_key,
        source_key_column="meter_serial",
        source_fk_column="meter_serial",
        target_table=EnergyEntity.METER_HES_BINDING.explorer_key,
        target_key_column="meter_serial",
        source_predicates=(
            OrphanFilterPredicate("is_current", equals=True),
            OrphanFilterPredicate("lifecycle_status", in_values=_ACTIVE_HES_REQUIRED_STATUSES),
        ),
    ),
    OrphanCheckRule(
        check_key=EnergyOrphanCheckKey.SERVICE_POINTS_MISSING_PREMISE.value,
        label="Service Points referencing un-synced Premises",
        source_entity_key=EnergyEntity.SERVICE_POINT.explorer_key,
        target_entity_key=EnergyEntity.PREMISE.explorer_key,
        source_table=EnergyEntity.SERVICE_POINT.explorer_key,
        source_key_column="service_point_code",
        source_fk_column="premise_code",
        target_table=EnergyEntity.PREMISE.explorer_key,
        target_key_column="premise_code",
        source_predicates=(OrphanFilterPredicate("premise_code", is_not_null=True),),
    ),
    OrphanCheckRule(
        check_key=EnergyOrphanCheckKey.SERVICE_POINTS_MISSING_CONSUMER.value,
        label="Service Points referencing un-synced Consumer accounts",
        source_entity_key=EnergyEntity.SERVICE_POINT.explorer_key,
        target_entity_key=EnergyEntity.CONSUMER.explorer_key,
        source_table=EnergyEntity.SERVICE_POINT.explorer_key,
        source_key_column="service_point_code",
        source_fk_column="account_number",
        target_table=EnergyEntity.CONSUMER.explorer_key,
        target_key_column="account_number",
        source_predicates=(OrphanFilterPredicate("account_number", is_not_null=True),),
    ),
    OrphanCheckRule(
        check_key=EnergyOrphanCheckKey.GRID_TOPOLOGY_MISSING_SERVICE_POINT.value,
        label="Grid Topology records referencing un-synced Service Points",
        source_entity_key=EnergyEntity.GRID_TOPOLOGY.explorer_key,
        target_entity_key=EnergyEntity.SERVICE_POINT.explorer_key,
        source_table=EnergyEntity.GRID_TOPOLOGY.explorer_key,
        source_key_column="service_point_code",
        source_fk_column="service_point_code",
        target_table=EnergyEntity.SERVICE_POINT.explorer_key,
        target_key_column="service_point_code",
    ),
)

__all__ = ["ENERGY_ORPHAN_CHECK_RULES", "EnergyOrphanCheckKey"]

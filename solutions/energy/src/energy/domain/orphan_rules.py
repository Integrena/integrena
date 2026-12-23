"""Declarative Energy referential-integrity OrphanCheckRule definitions."""

from __future__ import annotations

from energy.domain.models import (
    DataExplorerEntityKey,
    EnergyOrphanCheckKey,
    MeterLifecycleStatus,
)
from runtime.entity_specs import OrphanCheckRule, OrphanFilterPredicate

_ACTIVE_HES_REQUIRED_STATUSES: tuple[str, ...] = (
    MeterLifecycleStatus.INSTALLED.value,
    MeterLifecycleStatus.ENERGIZED.value,
    MeterLifecycleStatus.DISCONNECTED.value,
)

ENERGY_ORPHAN_CHECK_RULES: tuple[OrphanCheckRule, ...] = (
    OrphanCheckRule(
        check_key=EnergyOrphanCheckKey.METER_ASSETS_MISSING_SERVICE_POINT.value,
        label="Meter Assets referencing un-synced Service Points",
        source_entity_key=DataExplorerEntityKey.METER_ASSETS.value,
        target_entity_key=DataExplorerEntityKey.SERVICE_POINTS.value,
        source_table=DataExplorerEntityKey.METER_ASSETS.value,
        source_key_column="meter_serial",
        source_fk_column="service_point_code",
        target_table=DataExplorerEntityKey.SERVICE_POINTS.value,
        target_key_column="service_point_code",
        source_predicates=(
            OrphanFilterPredicate("is_current", equals=True),
            OrphanFilterPredicate("service_point_code", is_not_null=True),
        ),
    ),
    OrphanCheckRule(
        check_key=EnergyOrphanCheckKey.METER_ASSETS_MISSING_HES_BINDING.value,
        label="Active Meter Assets without a Head-End System routing binding",
        source_entity_key=DataExplorerEntityKey.METER_ASSETS.value,
        target_entity_key=DataExplorerEntityKey.METER_HES_BINDINGS.value,
        source_table=DataExplorerEntityKey.METER_ASSETS.value,
        source_key_column="meter_serial",
        source_fk_column="meter_serial",
        target_table=DataExplorerEntityKey.METER_HES_BINDINGS.value,
        target_key_column="meter_serial",
        source_predicates=(
            OrphanFilterPredicate("is_current", equals=True),
            OrphanFilterPredicate("lifecycle_status", in_values=_ACTIVE_HES_REQUIRED_STATUSES),
        ),
    ),
    OrphanCheckRule(
        check_key=EnergyOrphanCheckKey.SERVICE_POINTS_MISSING_PREMISE.value,
        label="Service Points referencing un-synced Premises",
        source_entity_key=DataExplorerEntityKey.SERVICE_POINTS.value,
        target_entity_key=DataExplorerEntityKey.PREMISES.value,
        source_table=DataExplorerEntityKey.SERVICE_POINTS.value,
        source_key_column="service_point_code",
        source_fk_column="premise_code",
        target_table=DataExplorerEntityKey.PREMISES.value,
        target_key_column="premise_code",
        source_predicates=(OrphanFilterPredicate("premise_code", is_not_null=True),),
    ),
    OrphanCheckRule(
        check_key=EnergyOrphanCheckKey.SERVICE_POINTS_MISSING_CONSUMER.value,
        label="Service Points referencing un-synced Consumer accounts",
        source_entity_key=DataExplorerEntityKey.SERVICE_POINTS.value,
        target_entity_key=DataExplorerEntityKey.CONSUMERS.value,
        source_table=DataExplorerEntityKey.SERVICE_POINTS.value,
        source_key_column="service_point_code",
        source_fk_column="account_number",
        target_table=DataExplorerEntityKey.CONSUMERS.value,
        target_key_column="account_number",
        source_predicates=(OrphanFilterPredicate("account_number", is_not_null=True),),
    ),
    OrphanCheckRule(
        check_key=EnergyOrphanCheckKey.GRID_TOPOLOGY_MISSING_SERVICE_POINT.value,
        label="Grid Topology records referencing un-synced Service Points",
        source_entity_key=DataExplorerEntityKey.GRID_TOPOLOGY.value,
        target_entity_key=DataExplorerEntityKey.SERVICE_POINTS.value,
        source_table=DataExplorerEntityKey.GRID_TOPOLOGY.value,
        source_key_column="service_point_code",
        source_fk_column="service_point_code",
        target_table=DataExplorerEntityKey.SERVICE_POINTS.value,
        target_key_column="service_point_code",
    ),
)

__all__ = ["ENERGY_ORPHAN_CHECK_RULES"]

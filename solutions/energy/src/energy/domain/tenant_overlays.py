"""Declarative multi-tenant partial unique index overlays for Energy PostgreSQL tables."""

from __future__ import annotations

from runtime import ScopedPartialIndexOverlaySpec, TenantTableOverlaySpec

ENERGY_TENANT_OVERLAY_SPECS: tuple[TenantTableOverlaySpec, ...] = (
    TenantTableOverlaySpec(
        table_name="consumers",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="consumers",
                index_name="uq_consumers_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="consumers",
                index_name="uq_consumers_primary_account",
                columns=("account_number",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="meter_assets",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="meter_assets",
                index_name="uq_meter_assets_current_serial",
                columns=("meter_serial",),
                where_sql="is_current = true AND is_primary = true",
            ),
            ScopedPartialIndexOverlaySpec(
                table="meter_assets",
                index_name="uq_meter_assets_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql=(
                    "is_current = true AND source_connection_id IS NOT NULL "
                    "AND external_entity_id IS NOT NULL"
                ),
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="service_orders",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="service_orders",
                index_name="uq_service_orders_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="service_orders",
                index_name="uq_service_orders_primary_external",
                columns=("external_order_id",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="work_orders",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="work_orders",
                index_name="uq_work_orders_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="work_orders",
                index_name="uq_work_orders_primary_external",
                columns=("external_work_order_id",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="premises",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="premises",
                index_name="uq_premises_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="premises",
                index_name="uq_premises_primary_code",
                columns=("premise_code",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="service_points",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="service_points",
                index_name="uq_service_points_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="service_points",
                index_name="uq_service_points_primary_code",
                columns=("service_point_code",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
    TenantTableOverlaySpec(
        table_name="grid_topology",
        partial_unique_indexes=(
            ScopedPartialIndexOverlaySpec(
                table="grid_topology",
                index_name="uq_grid_topology_connection_external",
                columns=("source_connection_id", "external_entity_id"),
                where_sql="source_connection_id IS NOT NULL AND external_entity_id IS NOT NULL",
            ),
            ScopedPartialIndexOverlaySpec(
                table="grid_topology",
                index_name="uq_grid_topology_primary_sp_code",
                columns=("service_point_code",),
                where_sql="is_primary = true AND record_lifecycle_state = 'ACTIVE'",
            ),
        ),
    ),
)

__all__ = ["ENERGY_TENANT_OVERLAY_SPECS"]

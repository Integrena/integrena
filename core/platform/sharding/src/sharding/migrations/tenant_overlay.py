"""Declarative, idempotent PG16 Multi-Tenant RLS, Named UQ & Composite-FK Overlay Engine."""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op
from sqlalchemy.engine import Connection

from runtime import (
    CompositeFkOverlaySpec,
    ScopedPartialIndexOverlaySpec,
    ScopedUniqueOverlaySpec,
    TenantTableOverlaySpec,
)
from sharding.migrations._ddl_primitives import (
    apply_composite_foreign_key,
    bind_executor,
    disable_tenant_rls_on_table,
    enable_tenant_rls_on_table,
    ensure_composite_parent_unique,
    safe_ident,
    scope_partial_index,
    scope_unique_constraint,
    unscope_partial_index,
    unscope_unique_constraint,
)
from sharding.migrations.tenant_overlay_specs import (
    PLATFORM_0001_OVERLAY_SPECS,
    PLATFORM_0001_TENANT_TABLES,
    PLATFORM_0002_OVERLAY_SPECS,
    PLATFORM_0002_SCOPED_UNIQUE_CONSTRAINTS,
    PLATFORM_0002_TENANT_TABLES,
    PLATFORM_0005_OVERLAY_SPECS,
    PLATFORM_0005_TENANT_TABLES,
    PLATFORM_0007_OVERLAY_SPECS,
    PLATFORM_0007_SCOPED_UNIQUE_CONSTRAINTS,
    PLATFORM_0007_TENANT_TABLES,
    PLATFORM_0008_OVERLAY_SPECS,
    PLATFORM_0008_TENANT_TABLES,
    PLATFORM_0010_OVERLAY_SPECS,
    PLATFORM_0010_SCOPED_PARTIAL_INDEXES,
    PLATFORM_0010_TENANT_TABLES,
    PLATFORM_0012_OVERLAY_SPECS,
    PLATFORM_0012_SCOPED_UNIQUE_CONSTRAINTS,
    PLATFORM_0012_TENANT_TABLES,
    PLATFORM_COMPOSITE_FK_PARENTS,
    PLATFORM_COMPOSITE_FOREIGN_KEYS,
    PLATFORM_SCOPED_PARTIAL_INDEXES,
    PLATFORM_SCOPED_UNIQUE_CONSTRAINTS,
)


def apply_module_tenant_overlays(
    connection: Connection,
    specs: Sequence[TenantTableOverlaySpec],
) -> None:
    """Apply idempotent PG16 RLS, scoped UQs/indexes & composite FKs for module/platform specs."""
    for spec in specs:
        enable_tenant_rls_on_table(spec.table_name, connection=connection)
        for uq in spec.unique_constraints:
            scope_unique_constraint(uq.table, uq.constraint_name, uq.columns, connection=connection)
        for pidx in spec.partial_unique_indexes:
            scope_partial_index(
                pidx.table, pidx.index_name, pidx.columns, pidx.where_sql, connection=connection
            )
        if spec.has_id_pk:
            ensure_composite_parent_unique(spec.table_name, connection=connection)
        for fk in spec.composite_foreign_keys:
            apply_composite_foreign_key(
                table=fk.table,
                fk_column=fk.fk_column,
                parent_table=fk.parent_table,
                parent_column=fk.parent_column,
                composite_name=fk.composite_name,
                on_delete_sql=fk.on_delete_sql,
                connection=connection,
            )


def apply_platform_multi_tenant_overlay() -> None:
    """Apply fail-closed PG RLS, composite uniques, and composite FKs across platform_0001 tables."""
    apply_module_tenant_overlays(op.get_bind(), PLATFORM_0001_OVERLAY_SPECS)


def apply_platform_workflow_correlations_overlay() -> None:
    """Apply fail-closed PG RLS and scoped unique constraint to platform_workflow_correlations."""
    apply_module_tenant_overlays(op.get_bind(), PLATFORM_0002_OVERLAY_SPECS)


def revert_platform_workflow_correlations_overlay() -> None:
    """Revert Multi-Tenant RLS overlay on platform_workflow_correlations back to dedicated schema."""
    conn = op.get_bind()
    for uq in reversed(PLATFORM_0002_SCOPED_UNIQUE_CONSTRAINTS):
        unscope_unique_constraint(uq.table, uq.constraint_name, uq.columns, connection=conn)
    for table_name in reversed(PLATFORM_0002_TENANT_TABLES):
        disable_tenant_rls_on_table(table_name, connection=conn)


def apply_platform_operational_calendar_overlay() -> None:
    """Apply fail-closed PG RLS to operational_calendar_events."""
    apply_module_tenant_overlays(op.get_bind(), PLATFORM_0005_OVERLAY_SPECS)


def revert_platform_operational_calendar_overlay() -> None:
    """Revert Multi-Tenant RLS overlay on operational_calendar_events back to dedicated schema."""
    conn = op.get_bind()
    for table_name in reversed(PLATFORM_0005_TENANT_TABLES):
        disable_tenant_rls_on_table(table_name, connection=conn)


def apply_platform_trace_record_links_overlay() -> None:
    """Apply fail-closed PG RLS and scoped unique constraint to trace_record_links."""
    apply_module_tenant_overlays(op.get_bind(), PLATFORM_0007_OVERLAY_SPECS)


def revert_platform_trace_record_links_overlay() -> None:
    """Revert Multi-Tenant RLS overlay on trace_record_links back to dedicated schema."""
    conn = op.get_bind()
    for uq in reversed(PLATFORM_0007_SCOPED_UNIQUE_CONSTRAINTS):
        unscope_unique_constraint(uq.table, uq.constraint_name, uq.columns, connection=conn)
    for table_name in reversed(PLATFORM_0007_TENANT_TABLES):
        disable_tenant_rls_on_table(table_name, connection=conn)


def apply_platform_workflow_index_overlay() -> None:
    """Apply fail-closed PG RLS to workflow_executions/schedules/checkpoints index tables."""
    apply_module_tenant_overlays(op.get_bind(), PLATFORM_0008_OVERLAY_SPECS)


def revert_platform_workflow_index_overlay() -> None:
    """Revert Multi-Tenant RLS overlay on workflow index tables back to dedicated schema."""
    conn = op.get_bind()
    for table_name in reversed(PLATFORM_0008_TENANT_TABLES):
        disable_tenant_rls_on_table(table_name, connection=conn)


def apply_platform_workflow_links_overlay() -> None:
    """Apply fail-closed PG RLS and scoped partial unique index to platform_workflow_links."""
    apply_module_tenant_overlays(op.get_bind(), PLATFORM_0010_OVERLAY_SPECS)


def revert_platform_workflow_links_overlay() -> None:
    """Revert Multi-Tenant RLS overlay on platform_workflow_links back to dedicated schema."""
    conn = op.get_bind()
    for pidx in reversed(PLATFORM_0010_SCOPED_PARTIAL_INDEXES):
        unscope_partial_index(
            pidx.table, pidx.index_name, pidx.columns, pidx.where_sql, connection=conn
        )
    for table_name in reversed(PLATFORM_0010_TENANT_TABLES):
        disable_tenant_rls_on_table(table_name, connection=conn)


def apply_platform_gold_gem_overlay() -> None:
    """Apply PG16 RLS to entity_sync_routes and re-scope global_entity_map unique lookup."""
    apply_module_tenant_overlays(op.get_bind(), PLATFORM_0012_OVERLAY_SPECS)


def revert_platform_gold_gem_overlay() -> None:
    """Revert Multi-Tenant RLS overlay on entity_sync_routes and gold global_entity_map."""
    conn = op.get_bind()
    for uq in reversed(PLATFORM_0012_SCOPED_UNIQUE_CONSTRAINTS):
        unscope_unique_constraint(uq.table, uq.constraint_name, uq.columns, connection=conn)
    for table_name in reversed(PLATFORM_0012_TENANT_TABLES):
        disable_tenant_rls_on_table(table_name, connection=conn)


def revert_platform_multi_tenant_overlay() -> None:
    """Revert Multi-Tenant RLS overlay back to Dedicated single-tenant platform schema."""
    conn = op.get_bind()
    exec_fn = bind_executor(conn)
    for fk in reversed(PLATFORM_COMPOSITE_FOREIGN_KEYS):
        tbl = safe_ident(fk.table)
        col = safe_ident(fk.fk_column)
        parent = safe_ident(fk.parent_table)
        parent_col = safe_ident(fk.parent_column)
        cname = safe_ident(fk.composite_name)
        single_action = "SET NULL" if fk.on_delete_sql.startswith("SET NULL") else fk.on_delete_sql
        exec_fn(f"ALTER TABLE {tbl} DROP CONSTRAINT IF EXISTS {cname};")
        exec_fn(
            f"ALTER TABLE {tbl} ADD CONSTRAINT {tbl}_{col}_fkey "
            f"FOREIGN KEY ({col}) REFERENCES {parent} ({parent_col}) ON DELETE {single_action};"
        )
    for parent in reversed(PLATFORM_COMPOSITE_FK_PARENTS):
        tbl = safe_ident(parent)
        exec_fn(f"ALTER TABLE {tbl} DROP CONSTRAINT IF EXISTS uq_{tbl}_tenant_id_id;")
    for pidx in reversed(PLATFORM_SCOPED_PARTIAL_INDEXES):
        unscope_partial_index(
            pidx.table, pidx.index_name, pidx.columns, pidx.where_sql, connection=conn
        )
    for uq in reversed(PLATFORM_SCOPED_UNIQUE_CONSTRAINTS):
        unscope_unique_constraint(uq.table, uq.constraint_name, uq.columns, connection=conn)
    for table_name in reversed(PLATFORM_0001_TENANT_TABLES):
        disable_tenant_rls_on_table(table_name, connection=conn)


__all__ = [
    "CompositeFkOverlaySpec",
    "ScopedPartialIndexOverlaySpec",
    "ScopedUniqueOverlaySpec",
    "TenantTableOverlaySpec",
    "apply_module_tenant_overlays",
    "apply_platform_gold_gem_overlay",
    "apply_platform_multi_tenant_overlay",
    "apply_platform_operational_calendar_overlay",
    "apply_platform_trace_record_links_overlay",
    "apply_platform_workflow_correlations_overlay",
    "apply_platform_workflow_index_overlay",
    "apply_platform_workflow_links_overlay",
    "disable_tenant_rls_on_table",
    "enable_tenant_rls_on_table",
    "revert_platform_gold_gem_overlay",
    "revert_platform_multi_tenant_overlay",
    "revert_platform_operational_calendar_overlay",
    "revert_platform_trace_record_links_overlay",
    "revert_platform_workflow_correlations_overlay",
    "revert_platform_workflow_index_overlay",
    "revert_platform_workflow_links_overlay",
]

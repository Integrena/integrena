"""Declarative table, unique constraint, and composite FK specs for PG16 multi-tenant RLS."""

from __future__ import annotations

from runtime import (
    CompositeFkOverlaySpec,
    ScopedPartialIndexOverlaySpec,
    ScopedUniqueOverlaySpec,
    TenantTableOverlaySpec,
)

PLATFORM_0001_TENANT_TABLES: tuple[str, ...] = (
    "delivery_ledger",
    "audit_log",
    "trace_events",
    "replay_ledger",
    "raw_event_audit",
    "global_entity_map",
    "connections",
    "connection_entities",
    "sync_runs",
    "connection_oauth_tokens",
    "notification_routes",
    "notification_templates",
    "notification_cooldown_buckets",
    "notification_records",
    "notification_deliveries",
    "notification_inbox_states",
    "notification_user_preferences",
    "webhook_endpoints",
    "webhook_event_routes",
    "policies",
)

PLATFORM_0002_TENANT_TABLES: tuple[str, ...] = ("platform_workflow_correlations",)

PLATFORM_0005_TENANT_TABLES: tuple[str, ...] = ("operational_calendar_events",)

PLATFORM_0007_TENANT_TABLES: tuple[str, ...] = ("trace_record_links",)

PLATFORM_0008_TENANT_TABLES: tuple[str, ...] = (
    "workflow_executions_index",
    "workflow_schedules_index",
    "workflow_index_checkpoints",
)

PLATFORM_0010_TENANT_TABLES: tuple[str, ...] = ("platform_workflow_links",)

PLATFORM_0012_TENANT_TABLES: tuple[str, ...] = ("entity_sync_routes",)

PLATFORM_TENANT_TABLES: tuple[str, ...] = (
    PLATFORM_0001_TENANT_TABLES
    + PLATFORM_0002_TENANT_TABLES
    + PLATFORM_0005_TENANT_TABLES
    + PLATFORM_0007_TENANT_TABLES
    + PLATFORM_0008_TENANT_TABLES
    + PLATFORM_0010_TENANT_TABLES
    + PLATFORM_0012_TENANT_TABLES
)

PLATFORM_SCOPED_UNIQUE_CONSTRAINTS: tuple[ScopedUniqueOverlaySpec, ...] = (
    ScopedUniqueOverlaySpec(
        "delivery_ledger", "uq_delivery_ledger_idempotency_key", ("idempotency_key",)
    ),
    ScopedUniqueOverlaySpec(
        "replay_ledger", "uq_replay_ledger_idempotency_key", ("idempotency_key",)
    ),
    ScopedUniqueOverlaySpec("connections", "uq_connections_slug", ("slug",)),
    ScopedUniqueOverlaySpec(
        "connection_entities",
        "uq_connection_entities_source",
        ("connection_id", "source_entity_name"),
    ),
    ScopedUniqueOverlaySpec(
        "connection_oauth_tokens", "uq_connection_oauth_tokens_connection_id", ("connection_id",)
    ),
    ScopedUniqueOverlaySpec(
        "notification_templates",
        "uq_notification_templates_event_channel",
        ("event_type", "channel"),
    ),
    ScopedUniqueOverlaySpec(
        "notification_cooldown_buckets",
        "uq_notification_cooldown_buckets_key",
        ("route_id", "dedup_key", "bucket_epoch"),
    ),
    ScopedUniqueOverlaySpec(
        "notification_records", "uq_notification_records_idempotency_key", ("idempotency_key",)
    ),
    ScopedUniqueOverlaySpec(
        "notification_inbox_states",
        "uq_notification_inbox_states_key",
        ("notification_id", "user_subject"),
    ),
    ScopedUniqueOverlaySpec(
        "notification_user_preferences",
        "uq_notification_user_prefs_key",
        ("user_subject", "event_type", "channel"),
    ),
    ScopedUniqueOverlaySpec("webhook_endpoints", "uq_webhook_endpoints_slug", ("endpoint_slug",)),
    ScopedUniqueOverlaySpec(
        "webhook_event_routes",
        "uq_webhook_routes_endpoint_pattern",
        ("endpoint_id", "event_pattern"),
    ),
    ScopedUniqueOverlaySpec("policies", "uq_policies_policy_key", ("policy_key",)),
)

PLATFORM_0002_SCOPED_UNIQUE_CONSTRAINTS: tuple[ScopedUniqueOverlaySpec, ...] = (
    ScopedUniqueOverlaySpec(
        "platform_workflow_correlations",
        "uq_pwc_module_corr_key",
        ("module_name", "correlation_key"),
    ),
)

PLATFORM_0007_SCOPED_UNIQUE_CONSTRAINTS: tuple[ScopedUniqueOverlaySpec, ...] = (
    ScopedUniqueOverlaySpec(
        "trace_record_links",
        "uq_trace_record_links_trace_entity_record",
        ("trace_id", "entity_key", "record_id"),
    ),
)

PLATFORM_SCOPED_PARTIAL_INDEXES: tuple[ScopedPartialIndexOverlaySpec, ...] = (
    ScopedPartialIndexOverlaySpec(
        table="raw_event_audit",
        index_name="uq_raw_event_audit_dedup_key",
        columns=("source_system", "event_type", "external_dedup_key"),
        where_sql="external_dedup_key IS NOT NULL",
    ),
)

PLATFORM_0010_SCOPED_PARTIAL_INDEXES: tuple[ScopedPartialIndexOverlaySpec, ...] = (
    ScopedPartialIndexOverlaySpec(
        table="platform_workflow_links",
        index_name="uq_pwl_active_corr_key",
        columns=("module_name", "correlation_key"),
        where_sql="link_kind <> 'LATE_CALLBACK_SUPPRESSED'",
    ),
)

PLATFORM_0012_SCOPED_UNIQUE_CONSTRAINTS: tuple[ScopedUniqueOverlaySpec, ...] = (
    ScopedUniqueOverlaySpec(
        "global_entity_map",
        "uq_gem_external_lookup",
        ("connection_id", "external_entity", "external_id"),
    ),
    ScopedUniqueOverlaySpec(
        "entity_sync_routes",
        "uq_entity_sync_routes_pair",
        ("entity_type", "source_connection_id", "target_connection_id"),
    ),
)

PLATFORM_COMPOSITE_FK_PARENTS: tuple[str, ...] = (
    "connections",
    "connection_entities",
    "notification_routes",
    "notification_records",
    "webhook_endpoints",
)


def _fk(
    table: str,
    fk_column: str,
    parent_table: str,
    *,
    parent_column: str = "id",
    on_delete_sql: str = "CASCADE",
) -> CompositeFkOverlaySpec:
    return CompositeFkOverlaySpec(
        table=table,
        fk_column=fk_column,
        parent_table=parent_table,
        parent_column=parent_column,
        composite_name=f"fk_{table}_tenant_{fk_column}",
        on_delete_sql=on_delete_sql,
    )


PLATFORM_COMPOSITE_FOREIGN_KEYS: tuple[CompositeFkOverlaySpec, ...] = (
    _fk("connection_entities", "connection_id", "connections"),
    _fk("sync_runs", "connection_entity_id", "connection_entities"),
    _fk("connection_oauth_tokens", "connection_id", "connections"),
    _fk("notification_cooldown_buckets", "route_id", "notification_routes"),
    _fk("notification_deliveries", "notification_id", "notification_records"),
    _fk(
        "notification_deliveries",
        "route_id",
        "notification_routes",
        on_delete_sql="SET NULL (route_id)",
    ),
    _fk("notification_inbox_states", "notification_id", "notification_records"),
    _fk(
        "webhook_endpoints",
        "bound_connection_id",
        "connections",
        on_delete_sql="SET NULL (bound_connection_id)",
    ),
    _fk("webhook_event_routes", "endpoint_id", "webhook_endpoints"),
)


def _assemble_overlay_specs(
    tables: tuple[str, ...],
    unique_constraints: tuple[ScopedUniqueOverlaySpec, ...] = (),
    partial_indexes: tuple[ScopedPartialIndexOverlaySpec, ...] = (),
    composite_fks: tuple[CompositeFkOverlaySpec, ...] = (),
    fk_parents: frozenset[str] = frozenset(),
) -> tuple[TenantTableOverlaySpec, ...]:
    return tuple(
        TenantTableOverlaySpec(
            table_name=tbl,
            unique_constraints=tuple(u for u in unique_constraints if u.table == tbl),
            partial_unique_indexes=tuple(p for p in partial_indexes if p.table == tbl),
            composite_foreign_keys=tuple(f for f in composite_fks if f.table == tbl),
            has_id_pk=(tbl in fk_parents),
        )
        for tbl in tables
    )


def build_platform_0001_overlay_specs() -> tuple[TenantTableOverlaySpec, ...]:
    """Assemble overlay specs for the 20 tables introduced in ``platform_0001``."""
    return _assemble_overlay_specs(
        PLATFORM_0001_TENANT_TABLES,
        PLATFORM_SCOPED_UNIQUE_CONSTRAINTS,
        PLATFORM_SCOPED_PARTIAL_INDEXES,
        PLATFORM_COMPOSITE_FOREIGN_KEYS,
        frozenset(PLATFORM_COMPOSITE_FK_PARENTS),
    )


def build_platform_0002_overlay_specs() -> tuple[TenantTableOverlaySpec, ...]:
    """Assemble overlay specs for ``platform_workflow_correlations`` (``platform_0002``)."""
    return _assemble_overlay_specs(
        PLATFORM_0002_TENANT_TABLES, PLATFORM_0002_SCOPED_UNIQUE_CONSTRAINTS
    )


def build_platform_0005_overlay_specs() -> tuple[TenantTableOverlaySpec, ...]:
    """Assemble overlay specs for ``operational_calendar_events`` (``platform_0005``)."""
    return _assemble_overlay_specs(PLATFORM_0005_TENANT_TABLES)


def build_platform_0007_overlay_specs() -> tuple[TenantTableOverlaySpec, ...]:
    """Assemble overlay specs for ``trace_record_links`` (``platform_0007``)."""
    return _assemble_overlay_specs(
        PLATFORM_0007_TENANT_TABLES, PLATFORM_0007_SCOPED_UNIQUE_CONSTRAINTS
    )


def build_platform_0008_overlay_specs() -> tuple[TenantTableOverlaySpec, ...]:
    """Assemble overlay specs for workflow index tables (``platform_0008``)."""
    return _assemble_overlay_specs(PLATFORM_0008_TENANT_TABLES)


def build_platform_0010_overlay_specs() -> tuple[TenantTableOverlaySpec, ...]:
    """Assemble overlay specs for ``platform_workflow_links`` (``platform_0010``)."""
    return _assemble_overlay_specs(
        PLATFORM_0010_TENANT_TABLES,
        partial_indexes=PLATFORM_0010_SCOPED_PARTIAL_INDEXES,
    )


def build_platform_0012_overlay_specs() -> tuple[TenantTableOverlaySpec, ...]:
    """Assemble overlay specs for ``entity_sync_routes`` and upgraded ``global_entity_map``."""
    return (
        TenantTableOverlaySpec(
            table_name="global_entity_map",
            unique_constraints=(PLATFORM_0012_SCOPED_UNIQUE_CONSTRAINTS[0],),
        ),
        TenantTableOverlaySpec(
            table_name="entity_sync_routes",
            unique_constraints=(PLATFORM_0012_SCOPED_UNIQUE_CONSTRAINTS[1],),
        ),
    )


def build_platform_overlay_specs() -> tuple[TenantTableOverlaySpec, ...]:
    """Assemble ``TenantTableOverlaySpec`` sequence representing all 28 platform tenant tables."""
    by_table: dict[str, TenantTableOverlaySpec] = {}
    for spec in (
        build_platform_0001_overlay_specs()
        + build_platform_0002_overlay_specs()
        + build_platform_0005_overlay_specs()
        + build_platform_0007_overlay_specs()
        + build_platform_0008_overlay_specs()
        + build_platform_0010_overlay_specs()
        + build_platform_0012_overlay_specs()
    ):
        by_table[spec.table_name] = spec
    return tuple(by_table.values())


PLATFORM_0001_OVERLAY_SPECS = build_platform_0001_overlay_specs()
PLATFORM_0002_OVERLAY_SPECS = build_platform_0002_overlay_specs()
PLATFORM_0005_OVERLAY_SPECS = build_platform_0005_overlay_specs()
PLATFORM_0007_OVERLAY_SPECS = build_platform_0007_overlay_specs()
PLATFORM_0008_OVERLAY_SPECS = build_platform_0008_overlay_specs()
PLATFORM_0010_OVERLAY_SPECS = build_platform_0010_overlay_specs()
PLATFORM_0012_OVERLAY_SPECS = build_platform_0012_overlay_specs()
PLATFORM_OVERLAY_SPECS = build_platform_overlay_specs()

__all__ = [
    "PLATFORM_0001_OVERLAY_SPECS",
    "PLATFORM_0001_TENANT_TABLES",
    "PLATFORM_0002_OVERLAY_SPECS",
    "PLATFORM_0002_SCOPED_UNIQUE_CONSTRAINTS",
    "PLATFORM_0002_TENANT_TABLES",
    "PLATFORM_0005_OVERLAY_SPECS",
    "PLATFORM_0005_TENANT_TABLES",
    "PLATFORM_0007_OVERLAY_SPECS",
    "PLATFORM_0007_SCOPED_UNIQUE_CONSTRAINTS",
    "PLATFORM_0007_TENANT_TABLES",
    "PLATFORM_0008_OVERLAY_SPECS",
    "PLATFORM_0008_TENANT_TABLES",
    "PLATFORM_0010_OVERLAY_SPECS",
    "PLATFORM_0010_SCOPED_PARTIAL_INDEXES",
    "PLATFORM_0010_TENANT_TABLES",
    "PLATFORM_0012_OVERLAY_SPECS",
    "PLATFORM_0012_SCOPED_UNIQUE_CONSTRAINTS",
    "PLATFORM_0012_TENANT_TABLES",
    "PLATFORM_COMPOSITE_FK_PARENTS",
    "PLATFORM_COMPOSITE_FOREIGN_KEYS",
    "PLATFORM_OVERLAY_SPECS",
    "PLATFORM_SCOPED_PARTIAL_INDEXES",
    "PLATFORM_SCOPED_UNIQUE_CONSTRAINTS",
    "PLATFORM_TENANT_TABLES",
    "build_platform_0001_overlay_specs",
    "build_platform_0002_overlay_specs",
    "build_platform_0005_overlay_specs",
    "build_platform_0007_overlay_specs",
    "build_platform_0008_overlay_specs",
    "build_platform_0010_overlay_specs",
    "build_platform_0012_overlay_specs",
    "build_platform_overlay_specs",
]

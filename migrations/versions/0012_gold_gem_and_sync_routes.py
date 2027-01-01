"""Upgrade global_entity_map to GOLD hub-and-spoke CRUD schema and add entity_sync_routes.

Revision ID: platform_0012
Revises: platform_0011
Create Date: 2026-12-31 19:30:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "platform_0012"
down_revision: str | Sequence[str] | None = "platform_0011"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # 1. Pure V0 upgrade of global_entity_map (1-row-per-app, 1-to-Many safe, tombstones, observability)
    op.execute("ALTER TABLE global_entity_map DROP CONSTRAINT IF EXISTS uq_gem_canonical_lookup")
    op.execute("ALTER TABLE global_entity_map DROP CONSTRAINT IF EXISTS uq_gem_external_lookup")
    op.execute("DROP INDEX IF EXISTS ix_global_entity_map_canonical_id")

    op.alter_column(
        "global_entity_map",
        "canonical_id",
        new_column_name="canonical_row_id",
        existing_type=sa.String(length=128),
        nullable=False,
    )
    op.add_column("global_entity_map", sa.Column("group_id", sa.String(length=64), nullable=True))
    op.add_column(
        "global_entity_map", sa.Column("connection_id", sa.String(length=64), nullable=True)
    )
    op.add_column(
        "global_entity_map", sa.Column("external_entity", sa.String(length=128), nullable=True)
    )
    op.add_column(
        "global_entity_map", sa.Column("natural_key", sa.String(length=256), nullable=True)
    )
    op.add_column(
        "global_entity_map", sa.Column("parent_group_id", sa.String(length=64), nullable=True)
    )
    op.add_column(
        "global_entity_map",
        sa.Column("is_origin", sa.Boolean(), nullable=False, server_default=sa.text("false")),
    )
    op.add_column(
        "global_entity_map",
        sa.Column("lifecycle_state", sa.String(length=24), nullable=False, server_default="ACTIVE"),
    )
    op.add_column(
        "global_entity_map",
        sa.Column("last_operation", sa.String(length=16), nullable=False, server_default="CREATE"),
    )
    op.add_column(
        "global_entity_map",
        sa.Column("match_status", sa.String(length=24), nullable=False, server_default="MATCHED"),
    )
    op.add_column(
        "global_entity_map",
        sa.Column("sync_status", sa.String(length=24), nullable=False, server_default="SYNCED"),
    )
    op.add_column(
        "global_entity_map", sa.Column("external_version", sa.String(length=128), nullable=True)
    )
    op.add_column(
        "global_entity_map",
        sa.Column("last_event_at_utc", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "global_entity_map", sa.Column("last_trace_id", sa.String(length=128), nullable=True)
    )
    op.add_column(
        "global_entity_map", sa.Column("last_error_code", sa.String(length=64), nullable=True)
    )
    op.add_column(
        "global_entity_map", sa.Column("last_error_summary", sa.String(length=512), nullable=True)
    )
    op.add_column(
        "global_entity_map",
        sa.Column("deleted_at_utc", sa.DateTime(timezone=True), nullable=True),
    )

    op.execute(
        "UPDATE global_entity_map "
        "SET group_id = COALESCE(group_id, canonical_row_id), "
        "connection_id = COALESCE(connection_id, external_system), "
        "external_entity = COALESCE(external_entity, entity_type)"
    )
    op.alter_column("global_entity_map", "group_id", nullable=False)
    op.alter_column("global_entity_map", "connection_id", nullable=False)
    op.alter_column("global_entity_map", "external_entity", nullable=False)

    op.create_check_constraint("ck_gem_group_id", "global_entity_map", "btrim(group_id) <> ''")
    op.create_check_constraint(
        "ck_gem_canonical_row_id", "global_entity_map", "btrim(canonical_row_id) <> ''"
    )
    op.create_check_constraint(
        "ck_gem_connection_id", "global_entity_map", "btrim(connection_id) <> ''"
    )
    op.create_check_constraint(
        "ck_gem_external_entity", "global_entity_map", "btrim(external_entity) <> ''"
    )
    op.create_check_constraint(
        "ck_gem_lifecycle_state",
        "global_entity_map",
        "lifecycle_state IN ('ACTIVE', 'DELETED', 'MERGED', 'ARCHIVED')",
    )
    op.create_check_constraint(
        "ck_gem_last_operation",
        "global_entity_map",
        "last_operation IN ('INITIAL_SYNC', 'CREATE', 'UPDATE', 'DELETE')",
    )
    op.create_check_constraint(
        "ck_gem_match_status",
        "global_entity_map",
        "match_status IN ('MATCHED', 'UNMATCHED', 'CONFLICT')",
    )
    op.create_check_constraint(
        "ck_gem_sync_status",
        "global_entity_map",
        "sync_status IN ('SYNCED', 'PENDING_CREATE', 'PENDING_UPDATE', 'PENDING_DELETE', 'FAILED', 'CONFLICT')",
    )
    op.create_check_constraint(
        "ck_gem_tombstone_timestamp",
        "global_entity_map",
        "(lifecycle_state = 'DELETED' AND deleted_at_utc IS NOT NULL) "
        "OR (lifecycle_state <> 'DELETED' AND deleted_at_utc IS NULL)",
    )
    op.create_unique_constraint(
        "uq_gem_external_lookup",
        "global_entity_map",
        ["connection_id", "external_entity", "external_id"],
    )
    op.create_index("ix_global_entity_map_connection_id", "global_entity_map", ["connection_id"])
    op.create_index(
        "ix_gem_group_lookup",
        "global_entity_map",
        ["entity_type", "group_id", "connection_id"],
    )
    op.create_index("ix_gem_natural_key", "global_entity_map", ["entity_type", "natural_key"])
    op.create_index(
        "ix_gem_canonical_row", "global_entity_map", ["entity_type", "canonical_row_id"]
    )
    op.create_index("ix_gem_parent_group", "global_entity_map", ["parent_group_id"])
    op.create_index("ix_gem_last_trace", "global_entity_map", ["last_trace_id"])
    op.create_index(
        "ix_gem_failed_status",
        "global_entity_map",
        ["sync_status", sa.text("updated_at_utc DESC")],
        postgresql_where=sa.text("sync_status IN ('FAILED', 'CONFLICT')"),
    )

    # 2. Cross-app EntitySyncRoute propagation policies (first-class App-to-App workflows)
    op.create_table(
        "entity_sync_routes",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("name", sa.String(length=160), nullable=False),
        sa.Column("entity_type", sa.String(length=64), nullable=False),
        sa.Column("source_connection_id", sa.String(length=64), nullable=False),
        sa.Column("target_connection_id", sa.String(length=64), nullable=False),
        sa.Column("sync_direction", sa.String(length=16), nullable=False, server_default="ONE_WAY"),
        sa.Column(
            "allowed_operations_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text('\'["CREATE","UPDATE","DELETE"]\'::jsonb'),
        ),
        sa.Column(
            "synced_fields_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.Column(
            "field_owners_json",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "conflict_policy",
            sa.String(length=32),
            nullable=False,
            server_default="FIELD_OWNERSHIP",
        ),
        sa.Column(
            "dispatch_mode", sa.String(length=24), nullable=False, server_default="FAST_STREAM"
        ),
        sa.Column("parent_entity_type", sa.String(length=64), nullable=True),
        sa.Column("is_enabled", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint("btrim(name) <> ''", name="ck_entity_sync_routes_name"),
        sa.CheckConstraint("btrim(entity_type) <> ''", name="ck_entity_sync_routes_entity_type"),
        sa.CheckConstraint(
            "source_connection_id <> target_connection_id",
            name="ck_entity_sync_routes_distinct_conns",
        ),
        sa.CheckConstraint(
            "sync_direction IN ('ONE_WAY', 'TWO_WAY')",
            name="ck_entity_sync_routes_direction",
        ),
        sa.CheckConstraint(
            "conflict_policy IN ('FIELD_OWNERSHIP', 'LAST_WRITE_WINS', 'PRIMARY_WINS', 'MANUAL_CONFLICT_QUEUE')",
            name="ck_entity_sync_routes_conflict_policy",
        ),
        sa.CheckConstraint(
            "dispatch_mode IN ('FAST_STREAM', 'TEMPORAL_SAGA')",
            name="ck_entity_sync_routes_dispatch_mode",
        ),
        sa.UniqueConstraint(
            "entity_type",
            "source_connection_id",
            "target_connection_id",
            name="uq_entity_sync_routes_pair",
        ),
    )
    op.create_index(
        "ix_entity_sync_routes_source_connection_id",
        "entity_sync_routes",
        ["source_connection_id"],
    )
    op.create_index(
        "ix_entity_sync_routes_target_connection_id",
        "entity_sync_routes",
        ["target_connection_id"],
    )
    op.create_index(
        "ix_entity_sync_routes_entity_enabled",
        "entity_sync_routes",
        ["entity_type", "is_enabled"],
    )


def downgrade() -> None:
    op.drop_table("entity_sync_routes")
    op.drop_index("ix_gem_failed_status", table_name="global_entity_map")
    op.drop_index("ix_gem_last_trace", table_name="global_entity_map")
    op.drop_index("ix_gem_parent_group", table_name="global_entity_map")
    op.drop_index("ix_gem_canonical_row", table_name="global_entity_map")
    op.drop_index("ix_gem_natural_key", table_name="global_entity_map")
    op.drop_index("ix_gem_group_lookup", table_name="global_entity_map")
    op.drop_index("ix_global_entity_map_connection_id", table_name="global_entity_map")
    op.execute("ALTER TABLE global_entity_map DROP CONSTRAINT IF EXISTS uq_gem_external_lookup")
    for ck in (
        "ck_gem_tombstone_timestamp",
        "ck_gem_sync_status",
        "ck_gem_match_status",
        "ck_gem_last_operation",
        "ck_gem_lifecycle_state",
        "ck_gem_external_entity",
        "ck_gem_connection_id",
        "ck_gem_canonical_row_id",
        "ck_gem_group_id",
    ):
        op.drop_constraint(ck, "global_entity_map", type_="check")
    for col in (
        "deleted_at_utc",
        "last_error_summary",
        "last_error_code",
        "last_trace_id",
        "last_event_at_utc",
        "external_version",
        "sync_status",
        "match_status",
        "last_operation",
        "lifecycle_state",
        "is_origin",
        "parent_group_id",
        "natural_key",
        "external_entity",
        "connection_id",
        "group_id",
    ):
        op.drop_column("global_entity_map", col)
    op.alter_column(
        "global_entity_map",
        "canonical_row_id",
        new_column_name="canonical_id",
        existing_type=sa.String(length=128),
        nullable=False,
    )
    op.create_unique_constraint(
        "uq_gem_external_lookup",
        "global_entity_map",
        ["entity_type", "external_system", "external_id"],
    )
    op.create_unique_constraint(
        "uq_gem_canonical_lookup",
        "global_entity_map",
        ["entity_type", "canonical_id", "external_system"],
    )
    op.create_index("ix_global_entity_map_canonical_id", "global_entity_map", ["canonical_id"])

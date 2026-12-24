"""HES On-Demand Profile Read control-plane tables (dedicated cell, zero tenant_id).

Revision ID: energy_0003
Revises: energy_0002
Create Date: 2026-12-24 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "energy_0003"
down_revision: str | Sequence[str] | None = "energy_0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "profile_read_batches",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column("source_system", sa.String(length=64), nullable=False),
        sa.Column("request_id", sa.String(length=128), nullable=False),
        sa.Column("request_fingerprint_sha256", sa.String(length=64), nullable=False),
        sa.Column("key_reference", sa.String(length=128), nullable=True),
        sa.Column("profile_name", sa.String(length=64), nullable=False),
        sa.Column("profile_obis", sa.String(length=32), nullable=False),
        sa.Column("command_to", sa.String(length=16), nullable=False),
        sa.Column("priority", sa.String(length=16), nullable=False, server_default="NORMAL"),
        sa.Column("start_date_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("end_date_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("expiry_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("retry_count_limit", sa.Integer(), nullable=True),
        sa.Column("retry_interval_seconds", sa.Integer(), nullable=False, server_default="900"),
        sa.Column("total_devices", sa.Integer(), nullable=False),
        sa.Column("succeeded_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("partial_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("no_data_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("failed_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("expired_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="RECEIVED"),
        sa.Column("temporal_workflow_id", sa.String(length=160), nullable=False),
        sa.Column(
            "raw_event_id",
            sa.String(length=64),
            sa.ForeignKey("raw_event_audit.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("ack_timestamp_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "created_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.UniqueConstraint(
            "source_system", "request_id", name="uq_profile_read_batches_source_req"
        ),
        sa.CheckConstraint(
            "profile_name IN ('INSTANTANEOUS_PROFILE', 'DAILY_LOAD_PROFILE', "
            "'DELTA_LOAD_PROFILE', 'BILLING_PROFILE')",
            name="ck_prb_profile_name",
        ),
        sa.CheckConstraint("command_to IN ('Meter', 'HESDB')", name="ck_prb_command_to"),
        sa.CheckConstraint(
            "priority IN ('LOW', 'NORMAL', 'HIGH', 'CRITICAL')",
            name="ck_prb_priority",
        ),
        sa.CheckConstraint(
            "status IN ('RECEIVED', 'PROCESSING', 'COMPLETED', 'PARTIAL', 'FAILED', 'EXPIRED')",
            name="ck_prb_status",
        ),
        sa.CheckConstraint("total_devices >= 1", name="ck_prb_total_devices_pos"),
        sa.CheckConstraint("retry_interval_seconds >= 1", name="ck_prb_retry_interval_pos"),
        sa.CheckConstraint(
            "retry_count_limit IS NULL OR retry_count_limit >= 0",
            name="ck_prb_retry_count_non_neg",
        ),
    )
    op.create_index("ix_prb_profile_name", "profile_read_batches", ["profile_name"])
    op.create_index("ix_prb_temporal_workflow_id", "profile_read_batches", ["temporal_workflow_id"])
    op.create_index(
        "ix_prb_status_created",
        "profile_read_batches",
        ["status", sa.text("created_at_utc DESC")],
    )

    op.create_table(
        "profile_read_commands",
        sa.Column("id", sa.String(length=64), primary_key=True),
        sa.Column(
            "batch_id",
            sa.String(length=64),
            sa.ForeignKey("profile_read_batches.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("device_id", sa.String(length=128), nullable=False),
        sa.Column("tracking_id", sa.String(length=128), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="PENDING"),
        sa.Column("attempts_used", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("next_attempt_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("dispatch_lease_expires_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("hes_vendor", sa.String(length=64), nullable=True),
        sa.Column(
            "hes_connection_id",
            sa.String(length=64),
            sa.ForeignKey("connections.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("bronze_uri", sa.String(length=512), nullable=True),
        sa.Column(
            "delivery_ledger_id",
            sa.String(length=64),
            sa.ForeignKey("delivery_ledger.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column(
            "status_delivery_ledger_id",
            sa.String(length=64),
            sa.ForeignKey("delivery_ledger.id", ondelete="SET NULL"),
            nullable=True,
        ),
        sa.Column("records_published", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("execution_started_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("completed_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at_utc",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.UniqueConstraint("batch_id", "tracking_id", name="uq_prc_batch_tracking"),
        sa.CheckConstraint(
            "status IN ('PENDING', 'DISPATCHING', 'RETRY_SCHEDULED', 'SUCCESS', "
            "'PARTIAL_SUCCESS', 'NO_DATA', 'FAILED', 'EXPIRED')",
            name="ck_prc_status",
        ),
        sa.CheckConstraint("attempts_used >= 0", name="ck_prc_attempts_non_neg"),
        sa.CheckConstraint("records_published >= 0", name="ck_prc_records_non_neg"),
    )
    op.create_index("ix_prc_batch_id", "profile_read_commands", ["batch_id"])
    op.create_index("ix_prc_device_id", "profile_read_commands", ["device_id"])
    op.create_index("ix_prc_status", "profile_read_commands", ["status"])
    op.create_index("ix_prc_hes_vendor", "profile_read_commands", ["hes_vendor"])
    op.create_index(
        "ix_prc_due_chunk",
        "profile_read_commands",
        ["batch_id", "next_attempt_at_utc", "id"],
        postgresql_where=sa.text("next_attempt_at_utc IS NOT NULL"),
    )
    op.create_index(
        "ix_prc_stale_lease",
        "profile_read_commands",
        ["batch_id", "dispatch_lease_expires_at_utc"],
        postgresql_where=sa.text("status = 'DISPATCHING'"),
    )


def downgrade() -> None:
    op.drop_index("ix_prc_stale_lease", table_name="profile_read_commands")
    op.drop_index("ix_prc_due_chunk", table_name="profile_read_commands")
    op.drop_index("ix_prc_hes_vendor", table_name="profile_read_commands")
    op.drop_index("ix_prc_status", table_name="profile_read_commands")
    op.drop_index("ix_prc_device_id", table_name="profile_read_commands")
    op.drop_index("ix_prc_batch_id", table_name="profile_read_commands")
    op.drop_table("profile_read_commands")
    op.drop_index("ix_prb_status_created", table_name="profile_read_batches")
    op.drop_index("ix_prb_temporal_workflow_id", table_name="profile_read_batches")
    op.drop_index("ix_prb_profile_name", table_name="profile_read_batches")
    op.drop_table("profile_read_batches")

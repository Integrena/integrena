"""Add tiered stream payload pointers on raw_event_audit & delivery_ledger and REPLAY workflow link kind.

Revision ID: platform_0011
Revises: platform_0010
Create Date: 2026-12-31 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "platform_0011"
down_revision: str | Sequence[str] | None = "platform_0010"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # 1. raw_event_audit tiered hot-Kafka / cold packed-.igb byte-range pointers + remediation_hint
    op.add_column(
        "raw_event_audit", sa.Column("bronze_byte_offset", sa.BigInteger(), nullable=True)
    )
    op.add_column("raw_event_audit", sa.Column("bronze_byte_length", sa.Integer(), nullable=True))
    op.add_column("raw_event_audit", sa.Column("bronze_codec", sa.String(length=16), nullable=True))
    op.add_column(
        "raw_event_audit", sa.Column("bronze_frame_sha256", sa.String(length=64), nullable=True)
    )
    op.add_column(
        "raw_event_audit", sa.Column("payload_hot_ref", sa.String(length=512), nullable=True)
    )
    op.add_column(
        "raw_event_audit", sa.Column("source_stream_ref", sa.String(length=512), nullable=True)
    )
    op.add_column("raw_event_audit", sa.Column("remediation_hint", sa.Text(), nullable=True))

    op.drop_constraint("ck_raw_event_audit_payload_ref", "raw_event_audit", type_="check")
    op.create_check_constraint(
        "ck_raw_event_audit_payload_ref",
        "raw_event_audit",
        "request_payload_json IS NOT NULL OR bronze_uri IS NOT NULL OR payload_hot_ref IS NOT NULL",
    )
    op.create_check_constraint(
        "ck_raw_event_audit_bronze_range",
        "raw_event_audit",
        "(bronze_byte_offset IS NULL AND bronze_byte_length IS NULL) "
        "OR (bronze_uri IS NOT NULL AND bronze_byte_offset >= 0 AND bronze_byte_length > 0)",
    )
    op.create_index(
        "ix_raw_event_audit_hot_pending",
        "raw_event_audit",
        ["payload_hot_ref"],
        postgresql_where=sa.text("payload_hot_ref IS NOT NULL AND bronze_uri IS NULL"),
    )

    # 2. delivery_ledger tiered hot-Kafka / cold packed-.igb byte-range pointers
    op.add_column(
        "delivery_ledger", sa.Column("outbound_byte_offset", sa.BigInteger(), nullable=True)
    )
    op.add_column("delivery_ledger", sa.Column("outbound_byte_length", sa.Integer(), nullable=True))
    op.add_column(
        "delivery_ledger", sa.Column("outbound_codec", sa.String(length=16), nullable=True)
    )
    op.add_column(
        "delivery_ledger", sa.Column("outbound_frame_sha256", sa.String(length=64), nullable=True)
    )
    op.add_column(
        "delivery_ledger", sa.Column("payload_hot_ref", sa.String(length=512), nullable=True)
    )

    op.drop_constraint("ck_delivery_ledger_payload_ref", "delivery_ledger", type_="check")
    op.create_check_constraint(
        "ck_delivery_ledger_payload_ref",
        "delivery_ledger",
        "request_payload_json IS NOT NULL OR outbound_payload_uri IS NOT NULL OR payload_hot_ref IS NOT NULL",
    )
    op.create_check_constraint(
        "ck_delivery_ledger_outbound_range",
        "delivery_ledger",
        "(outbound_byte_offset IS NULL AND outbound_byte_length IS NULL) "
        "OR (outbound_payload_uri IS NOT NULL AND outbound_byte_offset >= 0 AND outbound_byte_length > 0)",
    )
    op.create_index(
        "ix_delivery_ledger_hot_pending",
        "delivery_ledger",
        ["payload_hot_ref"],
        postgresql_where=sa.text("payload_hot_ref IS NOT NULL AND outbound_payload_uri IS NULL"),
    )

    # 3. platform_workflow_links: allow REPLAY link_kind alongside original correlation_key
    op.drop_constraint("ck_pwl_link_kind_valid", "platform_workflow_links", type_="check")
    op.create_check_constraint(
        "ck_pwl_link_kind_valid",
        "platform_workflow_links",
        "link_kind IN ('ASYNC_CALLBACK', 'CHILD_WORKFLOW', 'CONTINUATION', "
        "'EXPIRY_SWEEP', 'LATE_CALLBACK_SUPPRESSED', 'REPLAY')",
    )
    op.drop_index("uq_pwl_active_corr_key", table_name="platform_workflow_links")
    op.create_index(
        "uq_pwl_active_corr_key",
        "platform_workflow_links",
        ["module_name", "correlation_key"],
        unique=True,
        postgresql_where=sa.text("link_kind NOT IN ('LATE_CALLBACK_SUPPRESSED', 'REPLAY')"),
    )


def downgrade() -> None:
    op.drop_index("uq_pwl_active_corr_key", table_name="platform_workflow_links")
    op.create_index(
        "uq_pwl_active_corr_key",
        "platform_workflow_links",
        ["module_name", "correlation_key"],
        unique=True,
        postgresql_where=sa.text("link_kind <> 'LATE_CALLBACK_SUPPRESSED'"),
    )
    op.drop_constraint("ck_pwl_link_kind_valid", "platform_workflow_links", type_="check")
    op.create_check_constraint(
        "ck_pwl_link_kind_valid",
        "platform_workflow_links",
        "link_kind IN ('ASYNC_CALLBACK', 'CHILD_WORKFLOW', 'CONTINUATION', "
        "'EXPIRY_SWEEP', 'LATE_CALLBACK_SUPPRESSED')",
    )

    op.drop_index("ix_delivery_ledger_hot_pending", table_name="delivery_ledger")
    op.drop_constraint("ck_delivery_ledger_outbound_range", "delivery_ledger", type_="check")
    op.drop_constraint("ck_delivery_ledger_payload_ref", "delivery_ledger", type_="check")
    op.create_check_constraint(
        "ck_delivery_ledger_payload_ref",
        "delivery_ledger",
        "request_payload_json IS NOT NULL OR outbound_payload_uri IS NOT NULL",
    )
    op.drop_column("delivery_ledger", "payload_hot_ref")
    op.drop_column("delivery_ledger", "outbound_frame_sha256")
    op.drop_column("delivery_ledger", "outbound_codec")
    op.drop_column("delivery_ledger", "outbound_byte_length")
    op.drop_column("delivery_ledger", "outbound_byte_offset")

    op.drop_index("ix_raw_event_audit_hot_pending", table_name="raw_event_audit")
    op.drop_constraint("ck_raw_event_audit_bronze_range", "raw_event_audit", type_="check")
    op.drop_constraint("ck_raw_event_audit_payload_ref", "raw_event_audit", type_="check")
    op.create_check_constraint(
        "ck_raw_event_audit_payload_ref",
        "raw_event_audit",
        "request_payload_json IS NOT NULL OR bronze_uri IS NOT NULL",
    )
    op.drop_column("raw_event_audit", "remediation_hint")
    op.drop_column("raw_event_audit", "source_stream_ref")
    op.drop_column("raw_event_audit", "payload_hot_ref")
    op.drop_column("raw_event_audit", "bronze_frame_sha256")
    op.drop_column("raw_event_audit", "bronze_codec")
    op.drop_column("raw_event_audit", "bronze_byte_length")
    op.drop_column("raw_event_audit", "bronze_byte_offset")

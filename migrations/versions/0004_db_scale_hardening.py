"""Platform scale hardening: autovacuum tuning, BRIN time indexes & inline JSONB TOAST caps.

Revision ID: platform_0004
Revises: platform_0003
Create Date: 2026-12-24 00:00:00+00:00
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from database.constants import MAX_INLINE_JSONB_BYTES

revision: str = "platform_0004"
down_revision: str | Sequence[str] | None = "platform_0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_HIGH_CHURN_PLATFORM_TABLES: tuple[str, ...] = (
    "delivery_ledger",
    "raw_event_audit",
    "sync_runs",
    "platform_workflow_correlations",
    "notification_records",
    "notification_deliveries",
)


def upgrade() -> None:
    for table in _HIGH_CHURN_PLATFORM_TABLES:
        op.execute(
            sa.text(
                f"ALTER TABLE {table} SET ("
                "autovacuum_vacuum_scale_factor = 0.02, "
                "autovacuum_analyze_scale_factor = 0.01, "
                "fillfactor = 90)"
            )
        )

    op.create_index(
        "ix_delivery_ledger_created_brin",
        "delivery_ledger",
        ["created_at_utc"],
        postgresql_using="brin",
    )
    op.create_index(
        "ix_raw_event_audit_received_brin",
        "raw_event_audit",
        ["received_at_utc"],
        postgresql_using="brin",
    )

    op.create_check_constraint(
        "ck_delivery_ledger_req_jsonb_size",
        "delivery_ledger",
        f"request_payload_json IS NULL OR pg_column_size(request_payload_json) <= {MAX_INLINE_JSONB_BYTES}",
    )
    op.create_check_constraint(
        "ck_delivery_ledger_resp_jsonb_size",
        "delivery_ledger",
        f"response_payload_json IS NULL OR pg_column_size(response_payload_json) <= {MAX_INLINE_JSONB_BYTES}",
    )
    op.create_check_constraint(
        "ck_raw_event_audit_req_jsonb_size",
        "raw_event_audit",
        f"request_payload_json IS NULL OR pg_column_size(request_payload_json) <= {MAX_INLINE_JSONB_BYTES}",
    )
    op.create_check_constraint(
        "ck_raw_event_audit_resp_jsonb_size",
        "raw_event_audit",
        f"response_payload_json IS NULL OR pg_column_size(response_payload_json) <= {MAX_INLINE_JSONB_BYTES}",
    )


def downgrade() -> None:
    op.drop_constraint("ck_raw_event_audit_resp_jsonb_size", "raw_event_audit", type_="check")
    op.drop_constraint("ck_raw_event_audit_req_jsonb_size", "raw_event_audit", type_="check")
    op.drop_constraint("ck_delivery_ledger_resp_jsonb_size", "delivery_ledger", type_="check")
    op.drop_constraint("ck_delivery_ledger_req_jsonb_size", "delivery_ledger", type_="check")

    op.drop_index("ix_raw_event_audit_received_brin", table_name="raw_event_audit")
    op.drop_index("ix_delivery_ledger_created_brin", table_name="delivery_ledger")

    for table in reversed(_HIGH_CHURN_PLATFORM_TABLES):
        op.execute(
            sa.text(
                f"ALTER TABLE {table} RESET ("
                "autovacuum_vacuum_scale_factor, "
                "autovacuum_analyze_scale_factor, "
                "fillfactor)"
            )
        )

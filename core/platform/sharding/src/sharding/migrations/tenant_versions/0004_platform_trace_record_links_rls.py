"""Multi-Tenant Data Plane RLS and scoped UQ overlay on trace_record_links."""

from __future__ import annotations

from collections.abc import Sequence

from sharding.migrations.tenant_overlay import (
    apply_platform_trace_record_links_overlay,
    revert_platform_trace_record_links_overlay,
)

revision: str = "sharding_rls_0004"
down_revision: str | tuple[str, ...] = ("sharding_rls_0003", "platform_0007")
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    apply_platform_trace_record_links_overlay()


def downgrade() -> None:
    revert_platform_trace_record_links_overlay()

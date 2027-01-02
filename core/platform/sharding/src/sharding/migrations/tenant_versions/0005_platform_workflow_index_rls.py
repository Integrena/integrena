"""Multi-Tenant Data Plane RLS overlay on workflow index tables (platform_0008)."""

from __future__ import annotations

from collections.abc import Sequence

from sharding.migrations.tenant_overlay import (
    apply_platform_workflow_index_overlay,
    revert_platform_workflow_index_overlay,
)

revision: str = "sharding_rls_0005"
down_revision: str | tuple[str, ...] = ("sharding_rls_0004", "platform_0008")
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    apply_platform_workflow_index_overlay()


def downgrade() -> None:
    revert_platform_workflow_index_overlay()

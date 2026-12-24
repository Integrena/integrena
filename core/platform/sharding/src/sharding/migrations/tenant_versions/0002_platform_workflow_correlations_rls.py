"""Multi-Tenant Data Plane RLS and scoped UQ overlay on platform_workflow_correlations."""

from __future__ import annotations

from collections.abc import Sequence

from sharding.migrations.tenant_overlay import (
    apply_platform_workflow_correlations_overlay,
    revert_platform_workflow_correlations_overlay,
)

revision: str = "sharding_rls_0002"
down_revision: str | tuple[str, ...] = ("sharding_rls_0001", "platform_0002")
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    apply_platform_workflow_correlations_overlay()


def downgrade() -> None:
    revert_platform_workflow_correlations_overlay()

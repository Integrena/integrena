"""Multi-Tenant Data Plane RLS and scoped partial unique index on platform_workflow_links."""

from __future__ import annotations

from collections.abc import Sequence

from sharding.migrations.tenant_overlay import (
    apply_platform_workflow_links_overlay,
    revert_platform_workflow_links_overlay,
)

revision: str = "sharding_rls_0006"
down_revision: str | tuple[str, ...] = ("sharding_rls_0005", "platform_0010")
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    apply_platform_workflow_links_overlay()


def downgrade() -> None:
    revert_platform_workflow_links_overlay()

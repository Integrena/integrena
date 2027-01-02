"""Multi-Tenant Data Plane RLS on entity_sync_routes and re-scoped global_entity_map unique."""

from __future__ import annotations

from collections.abc import Sequence

from sharding.migrations.tenant_overlay import (
    apply_platform_gold_gem_overlay,
    revert_platform_gold_gem_overlay,
)

revision: str = "sharding_rls_0007"
down_revision: str | tuple[str, ...] = ("sharding_rls_0006", "platform_0012")
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    apply_platform_gold_gem_overlay()


def downgrade() -> None:
    revert_platform_gold_gem_overlay()

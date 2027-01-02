"""Multi-Tenant Data Plane RLS overlay on operational_calendar_events."""

from __future__ import annotations

from collections.abc import Sequence

from sharding.migrations.tenant_overlay import (
    apply_platform_operational_calendar_overlay,
    revert_platform_operational_calendar_overlay,
)

revision: str = "sharding_rls_0003"
down_revision: str | tuple[str, ...] = ("sharding_rls_0002", "platform_0005")
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    apply_platform_operational_calendar_overlay()


def downgrade() -> None:
    revert_platform_operational_calendar_overlay()

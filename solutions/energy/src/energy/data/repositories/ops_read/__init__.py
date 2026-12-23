"""Read-only CQRS query repository package serving Energy Operations Cockpit views."""

from __future__ import annotations

from energy.data.repositories.ops_read.repository import SqlAlchemyOpsReadRepository

__all__ = ["SqlAlchemyOpsReadRepository"]

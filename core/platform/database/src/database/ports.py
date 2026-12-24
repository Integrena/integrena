"""Tenancy-agnostic async database session and SQL execution ports."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.elements import TextClause


class SqlRowsResultPort(Protocol):
    """Minimal result protocol satisfied by SQLAlchemy async query results."""

    def first(self) -> object: ...

    def all(self) -> Sequence[object]: ...


class AsyncSqlExecutorPort(Protocol):
    """Minimal async SQL execution protocol satisfied by AsyncSession and AsyncConnection."""

    async def execute(
        self,
        statement: TextClause,
        params: Mapping[str, object] | None = None,
    ) -> SqlRowsResultPort: ...


class TransactionalSqlProviderPort(Protocol):
    """Minimal transactional provider port satisfied by SessionProviderPort and test doubles."""

    def transaction(self) -> AbstractAsyncContextManager[AsyncSqlExecutorPort]:
        """Yield an auto-committing transactional SQL executor."""
        ...


class SessionProviderPort(Protocol):
    """Single DB session abstraction injected into all core/platform/* and module repositories.

    - Dedicated deployments bind ``DatabaseProvider`` (single isolated PostgreSQL database).
    - Shared deployments bind a scoped session provider applying transaction-local PostgreSQL RLS.
    """

    def session(self) -> AbstractAsyncContextManager[AsyncSession]:
        """Yield a single-transaction session (caller commits/rolls back once via UoW/runner)."""
        ...

    def transaction(self) -> AbstractAsyncContextManager[AsyncSession]:
        """Yield an auto-committing transactional session (commits on exit, rolls back on error)."""
        ...

    def read_only_snapshot_session(self) -> AbstractAsyncContextManager[AsyncSession]:
        """Yield a REPEATABLE READ READ ONLY snapshot transaction."""
        ...


__all__ = [
    "AsyncSqlExecutorPort",
    "SessionProviderPort",
    "SqlRowsResultPort",
    "TransactionalSqlProviderPort",
]

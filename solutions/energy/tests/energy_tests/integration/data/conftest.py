"""Shared nested-SAVEPOINT PostgreSQL 16 session fixture for energy_store narrow integration tests."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator

import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from database import DatabaseProvider

from ._pg_ops_fixtures import create_pg_db_provider


@pytest_asyncio.fixture
async def db_provider() -> AsyncIterator[DatabaseProvider]:
    """Provide a request-scoped DatabaseProvider bound to the local PostgreSQL test instance."""
    provider = create_pg_db_provider()
    try:
        yield provider
    finally:
        await provider.close()


@pytest_asyncio.fixture
async def db_session() -> AsyncIterator[AsyncSession]:
    """Yield an AsyncSession wrapped in a rolled-back outer transaction + SAVEPOINT."""
    url = os.environ.get(
        "INTEGRENA_DATABASE_URL",
        "postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
    )
    provider = DatabaseProvider.from_url(url)
    try:
        async with provider.engine.connect() as connection:
            outer_tx = await connection.begin()
            session = AsyncSession(
                bind=connection,
                expire_on_commit=False,
                join_transaction_mode="create_savepoint",
            )
            try:
                yield session
            finally:
                await session.close()
                await outer_tx.rollback()
    finally:
        await provider.close()

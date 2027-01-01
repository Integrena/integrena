"""Typed stub session and provider doubles for DatabaseProvider unit tests (zero mocks)."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from typing import cast

from sqlalchemy.ext.asyncio import AsyncSession

from energy.domain.models import BatchManifest, BatchManifestRepositoryPort
from seedwork import DomainError, Result


class StubBatchManifestRepo(BatchManifestRepositoryPort):
    """Minimal protocol-compliant in-memory BatchManifestRepositoryPort."""

    def __init__(self) -> None:
        self._by_id: dict[str, BatchManifest] = {}
        self._by_sha: dict[str, BatchManifest] = {}

    async def get_by_id(self, batch_id: str) -> BatchManifest | None:
        return self._by_id.get(batch_id)

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None:
        return self._by_sha.get(bronze_sha256)

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]:
        self._by_id[manifest.id] = manifest
        self._by_sha[manifest.bronze_sha256] = manifest
        return Result.ok(manifest)


class StubSession:
    """Minimal session stub recording commit/rollback lifecycle transitions."""

    def __init__(self) -> None:
        self.committed = False
        self.rolled_back = False

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True


class StubSessionProvider:
    """In-memory SessionProviderPort tracking each read/write session opened."""

    def __init__(self) -> None:
        self.sessions: list[StubSession] = []

    @contextlib.asynccontextmanager
    async def session(self) -> AsyncIterator[AsyncSession]:
        sess = StubSession()
        self.sessions.append(sess)
        yield cast("AsyncSession", sess)

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncSession]:
        sess = StubSession()
        self.sessions.append(sess)
        try:
            yield cast("AsyncSession", sess)
            await sess.commit()
        except BaseException:
            await sess.rollback()
            raise

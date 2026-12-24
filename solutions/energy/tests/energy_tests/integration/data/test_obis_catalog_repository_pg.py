"""SRP PostgreSQL 16 nested-SAVEPOINT integration tests for ObisCatalogRepository & Data Explorer."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import cast

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from database import SessionProviderPort
from energy.data.repositories import (
    CachedObisCatalogProvider,
    SqlAlchemyObisCatalogRepository,
)
from energy.domain.entity_specs_obis import OBIS_CODES_SPEC
from energy.domain.models import (
    ObisCatalogErrorCode,
    ObisCategory,
    ObisCodeDefinition,
    ObisResolutionSource,
)
from http_api import SqlAlchemyGenericEntityStore

pytestmark = pytest.mark.narrow_integration

_T0 = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


class _SessionWrapper:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @asynccontextmanager
    async def read_only_snapshot_session(self) -> AsyncIterator[AsyncSession]:
        yield self._session


def _build_def(
    *,
    code: str,
    name: str,
    vendor_scope: str | None = None,
) -> ObisCodeDefinition:
    return ObisCodeDefinition.create(
        raw_obis_code=code,
        vendor_scope=vendor_scope,
        display_name=name,
        plain_english_description=f"PG16 test definition for {name}.",
        category=ObisCategory.POWER_QUALITY,
        unit="V",
        unit_label="Volts",
        now_utc=_T0,
        actor="admin@utility.local",
        applicable_profiles=("INSTANTANEOUS_PROFILE",),
    ).unwrap()


@pytest.mark.asyncio
async def test_obis_catalog_nulls_not_distinct_blocks_duplicate_standard_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyObisCatalogRepository(db_session)
    _ = (await repo.create(_build_def(code="1.0.88.7.0.255", name="Standard First"))).unwrap()

    dup_res = await repo.create(_build_def(code="1-0:88.7.0*255", name="Standard Duplicate"))
    assert dup_res.is_err
    assert dup_res.unwrap_err().code == ObisCatalogErrorCode.OBIS_CODE_ALREADY_EXISTS.value


@pytest.mark.asyncio
async def test_obis_catalog_allows_vendor_override_alongside_standard_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyObisCatalogRepository(db_session)
    _ = (await repo.create(_build_def(code="1.0.88.7.0.255", name="Standard Custom"))).unwrap()
    _ = (
        await repo.create(
            _build_def(code="1.0.88.7.0.255", name="ZONOS Custom", vendor_scope="zonos")
        )
    ).unwrap()

    provider = CachedObisCatalogProvider(repo=repo, ttl_seconds=60.0)
    resolved = (await provider.resolve("1.0.88.7.0.255", vendor_scope="zonos")).unwrap()
    assert resolved.resolution_source is ObisResolutionSource.DATABASE_VENDOR
    assert resolved.display_name == "ZONOS Custom"


@pytest.mark.asyncio
async def test_obis_catalog_upsert_many_creates_updates_idempotently_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyObisCatalogRepository(db_session)
    item = _build_def(code="1.0.89.8.0.255", name="Auxiliary Register")

    first = (await repo.upsert_many([item])).unwrap()
    assert first == (1, 0)

    revised = item.with_updates(
        now_utc=_T0 + timedelta(minutes=5),
        actor="editor@utility.local",
        display_name="Auxiliary Register v2",
    ).unwrap()
    second = (await repo.upsert_many([revised])).unwrap()
    assert second == (0, 1)

    loaded = await repo.get_by_code(obis_code_canonical=item.obis_code_canonical)
    assert loaded is not None and loaded.display_name == "Auxiliary Register v2"


@pytest.mark.asyncio
async def test_obis_catalog_data_explorer_lists_spec_rows_pg(
    db_session: AsyncSession,
) -> None:
    repo = SqlAlchemyObisCatalogRepository(db_session)
    _ = (await repo.create(_build_def(code="1.0.89.8.0.255", name="Explorer Register"))).unwrap()

    store = SqlAlchemyGenericEntityStore(
        db_provider=cast(SessionProviderPort, _SessionWrapper(db_session))
    )
    page = await store.list_rows(
        OBIS_CODES_SPEC,
        query="89.8",
        connection_id=None,
        status=None,
        extra_filters={},
        limit=10,
        offset=0,
    )
    assert page.total_count >= 1
    assert any(r["obis_code_dotted"] == "1.0.89.8.0.255" for r in page.items)

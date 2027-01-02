"""SRP unit tests for OBIS catalog read queries (list, get, explain)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from energy.data.repositories import CachedObisCatalogProvider
from energy.domain.models import (
    ObisCatalogErrorCode,
    ObisCategory,
    ObisCodeDefinition,
    ObisResolutionSource,
)
from energy.use_cases.obis_catalog.queries import (
    ExplainObisCodeQuery,
    ExplainObisCodeUseCase,
    GetObisCodeQuery,
    GetObisCodeUseCase,
    ListObisCodesQuery,
    ListObisCodesUseCase,
)

from ._fakes import InMemoryObisCatalogRepo

_T0 = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


def _seed_item(*, code: str, vendor_scope: str | None = None) -> ObisCodeDefinition:
    return ObisCodeDefinition.create(
        raw_obis_code=code,
        vendor_scope=vendor_scope,
        display_name=f"Register {code}",
        plain_english_description="Test description.",
        category=ObisCategory.POWER_QUALITY,
        unit="V",
        unit_label="Volts",
        now_utc=_T0,
        actor="admin@utility.local",
    ).unwrap()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_list_obis_codes_filters_by_vendor_scope() -> None:
    repo = InMemoryObisCatalogRepo(
        [
            _seed_item(code="1.0.32.7.0.255"),
            _seed_item(code="1.0.32.7.0.255", vendor_scope="zonos"),
        ]
    )
    page = (
        await ListObisCodesUseCase(repo=repo).execute(ListObisCodesQuery(vendor_scope="zonos"))
    ).unwrap()
    assert page.total_count == 1
    assert page.items[0].vendor_scope == "zonos"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_get_obis_code_returns_matching_definition() -> None:
    item = _seed_item(code="1.0.32.7.0.255")
    repo = InMemoryObisCatalogRepo([item])
    found = (await GetObisCodeUseCase(repo=repo).execute(GetObisCodeQuery(item.id))).unwrap()
    assert found.id == item.id


@pytest.mark.unit
@pytest.mark.asyncio
async def test_get_obis_code_returns_not_found_for_missing_id() -> None:
    repo = InMemoryObisCatalogRepo()
    res = await GetObisCodeUseCase(repo=repo).execute(GetObisCodeQuery("ig_obis_missing"))
    assert res.is_err
    assert res.unwrap_err().code == ObisCatalogErrorCode.OBIS_CODE_NOT_FOUND.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_explain_obis_code_resolves_dual_format_input() -> None:
    item = _seed_item(code="1.0.32.7.0.255", vendor_scope="zonos")
    provider = CachedObisCatalogProvider(repo=InMemoryObisCatalogRepo([item]))
    explained = (
        await ExplainObisCodeUseCase(provider=provider).execute(
            ExplainObisCodeQuery(raw_obis_code="1-0:32.7.0*255", vendor_scope="zonos")
        )
    ).unwrap()
    assert explained.resolution_source is ObisResolutionSource.DATABASE_VENDOR
    assert explained.obis_code_dotted == "1.0.32.7.0.255"

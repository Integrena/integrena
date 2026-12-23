"""SRP unit tests for CachedObisCatalogProvider 3-tier resolution and deterministic TTL cache."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from energy.data.repositories import CachedObisCatalogProvider
from energy.domain.models import ObisCategory, ObisCodeDefinition, ObisResolutionSource

from ..use_cases.obis_catalog._fakes import InMemoryObisCatalogRepo

_T0 = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


def _make_def(
    *,
    code: str,
    name: str,
    vendor_scope: str | None = None,
) -> ObisCodeDefinition:
    return ObisCodeDefinition.create(
        raw_obis_code=code,
        vendor_scope=vendor_scope,
        display_name=name,
        plain_english_description=f"Description for {name}.",
        category=ObisCategory.ENERGY,
        unit="kWh",
        unit_label="Kilowatt-hours",
        now_utc=_T0,
        actor="admin@utility.local",
    ).unwrap()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cached_provider_prefers_vendor_override_over_standard() -> None:
    std = _make_def(code="1.0.1.8.0.255", name="DB Standard Import")
    zonos = _make_def(code="1.0.1.8.0.255", name="ZONOS Override Import", vendor_scope="zonos")
    provider = CachedObisCatalogProvider(repo=InMemoryObisCatalogRepo([std, zonos]))

    vendor_hit = (await provider.resolve("1-0:1.8.0*255", vendor_scope="zonos")).unwrap()
    assert vendor_hit.resolution_source is ObisResolutionSource.DATABASE_VENDOR
    assert vendor_hit.display_name == "ZONOS Override Import"

    std_hit = (await provider.resolve("1-0:1.8.0*255")).unwrap()
    assert std_hit.resolution_source is ObisResolutionSource.DATABASE_STANDARD
    assert std_hit.display_name == "DB Standard Import"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cached_provider_falls_back_to_builtin_seed_when_db_empty() -> None:
    provider = CachedObisCatalogProvider(repo=InMemoryObisCatalogRepo())
    resolved = (await provider.resolve("1.0.1.8.0.255")).unwrap()
    assert resolved.resolution_source is ObisResolutionSource.BUILTIN_SEED
    assert resolved.unit == "kWh"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cached_provider_falls_back_to_structural_decoder_for_unknown_code() -> None:
    provider = CachedObisCatalogProvider(repo=InMemoryObisCatalogRepo())
    resolved = (await provider.resolve("1.0.32.7.0.1")).unwrap()
    assert resolved.resolution_source is ObisResolutionSource.STRUCTURAL_DECODER
    assert resolved.unit == "V"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cached_provider_reloads_snapshot_after_ttl_expiry() -> None:
    now = [_T0]
    repo = InMemoryObisCatalogRepo()
    provider = CachedObisCatalogProvider(repo=repo, ttl_seconds=60.0, clock=lambda: now[0])

    first = (await provider.resolve("1.0.1.8.0.255")).unwrap()
    assert first.resolution_source is ObisResolutionSource.BUILTIN_SEED

    # Add a DB override; still serves cached snapshot before TTL expires
    override = _make_def(code="1.0.1.8.0.255", name="Updated After Seed")
    repo.items[override.id] = override
    now[0] = _T0 + timedelta(seconds=59)
    cached = (await provider.resolve("1.0.1.8.0.255")).unwrap()
    assert cached.resolution_source is ObisResolutionSource.BUILTIN_SEED

    # Advance past 60s TTL -> reloads from repository
    now[0] = _T0 + timedelta(seconds=61)
    refreshed = (await provider.resolve("1.0.1.8.0.255")).unwrap()
    assert refreshed.resolution_source is ObisResolutionSource.DATABASE_STANDARD
    assert refreshed.display_name == "Updated After Seed"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cached_provider_invalidate_cache_evicts_snapshot_immediately() -> None:
    repo = InMemoryObisCatalogRepo()
    provider = CachedObisCatalogProvider(repo=repo, ttl_seconds=60.0, clock=lambda: _T0)

    _ = (await provider.resolve("1.0.1.8.0.255")).unwrap()
    override = _make_def(code="1.0.1.8.0.255", name="Fresh Override")
    repo.items[override.id] = override
    provider.invalidate_cache()

    resolved = (await provider.resolve("1.0.1.8.0.255")).unwrap()
    assert resolved.display_name == "Fresh Override"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_cached_provider_identifies_diagnostic_sentinel() -> None:
    provider = CachedObisCatalogProvider(repo=InMemoryObisCatalogRepo())
    assert await provider.is_diagnostic_sentinel("255.255.255.255.255.255") is True
    assert await provider.is_diagnostic_sentinel("1.0.1.8.0.255") is False

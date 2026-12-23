"""TTL-cached 3-tier ObisCatalogProviderPort (DB vendor -> DB standard -> Tier-1 seed -> Tier-2 decoder)."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from energy.domain.models import (
    BUILTIN_OBIS_DEFINITIONS,
    ObisCatalogProviderPort,
    ObisCatalogRepositoryPort,
    ObisCode,
    ObisCodeDefinition,
    ObisExplanation,
    ObisResolutionSource,
)
from energy.domain.rules import decode_obis_structurally
from seedwork import DomainError, Result, TtlCache, utc_now

DEFAULT_OBIS_CACHE_TTL_SECONDS = 60.0


@dataclass(frozen=True)
class _ObisSnapshot:
    """Immutable indexed lookup snapshot cached in memory for zero-DB hot-path reads."""

    by_key: MappingProxyType[tuple[str, str | None], ObisCodeDefinition]


def _build_snapshot(definitions: tuple[ObisCodeDefinition, ...]) -> _ObisSnapshot:
    indexed: dict[tuple[str, str | None], ObisCodeDefinition] = {}
    for item in definitions:
        indexed[(item.obis_code_canonical, item.vendor_scope)] = item
    return _ObisSnapshot(by_key=MappingProxyType(indexed))


_BUILTIN_INDEX: MappingProxyType[str, ObisCodeDefinition] = MappingProxyType(
    {item.obis_code_canonical: item for item in BUILTIN_OBIS_DEFINITIONS}
)


def _definition_to_explanation(
    definition: ObisCodeDefinition,
    *,
    source: ObisResolutionSource,
) -> ObisExplanation:
    return ObisExplanation(
        obis_code_canonical=definition.obis_code_canonical,
        obis_code_dotted=definition.obis_code_dotted,
        display_name=definition.display_name,
        plain_english_description=definition.plain_english_description,
        category=definition.category,
        reading_kind=definition.reading_kind,
        unit=definition.unit,
        unit_label=definition.unit_label,
        tariff_tier=definition.tariff_tier,
        applicable_profiles=definition.applicable_profiles,
        is_diagnostic_sentinel=definition.is_diagnostic_sentinel,
        vendor_scope=definition.vendor_scope,
        resolution_source=source,
    )


class CachedObisCatalogProvider(ObisCatalogProviderPort):
    """In-process 60s TTL-cached 3-tier OBIS resolver backed by PostgreSQL."""

    def __init__(
        self,
        *,
        repo: ObisCatalogRepositoryPort | None = None,
        ttl_seconds: float = DEFAULT_OBIS_CACHE_TTL_SECONDS,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = repo
        self._cache: TtlCache[_ObisSnapshot] = TtlCache(
            ttl_seconds=ttl_seconds,
            clock=clock,
        )

    async def _load_snapshot(self) -> _ObisSnapshot:
        cached = self._cache.get()
        if cached is not None:
            return cached
        if self._repo is None:
            snapshot = _ObisSnapshot(by_key=MappingProxyType({}))
            self._cache.set(snapshot)
            return snapshot
        rows = await self._repo.list_all_active()
        snapshot = _build_snapshot(rows)
        self._cache.set(snapshot)
        return snapshot

    async def resolve(
        self,
        raw_obis: str,
        *,
        vendor_scope: str | None = None,
    ) -> Result[ObisExplanation, DomainError]:
        parsed_res = ObisCode.parse(raw_obis)
        if parsed_res.is_err:
            return Result.fail(parsed_res.unwrap_err())
        parsed = parsed_res.unwrap()
        canonical = parsed.canonical
        clean_vendor = (
            vendor_scope.strip().lower() if vendor_scope and vendor_scope.strip() else None
        )

        snapshot = await self._load_snapshot()
        if clean_vendor is not None:
            vendor_hit = snapshot.by_key.get((canonical, clean_vendor))
            if vendor_hit is not None:
                return Result.ok(
                    _definition_to_explanation(
                        vendor_hit, source=ObisResolutionSource.DATABASE_VENDOR
                    )
                )

        standard_hit = snapshot.by_key.get((canonical, None))
        if standard_hit is not None:
            return Result.ok(
                _definition_to_explanation(
                    standard_hit, source=ObisResolutionSource.DATABASE_STANDARD
                )
            )

        builtin_hit = _BUILTIN_INDEX.get(canonical)
        if builtin_hit is not None:
            return Result.ok(
                _definition_to_explanation(builtin_hit, source=ObisResolutionSource.BUILTIN_SEED)
            )

        return decode_obis_structurally(parsed)

    async def is_diagnostic_sentinel(
        self,
        raw_obis: str,
        *,
        vendor_scope: str | None = None,
    ) -> bool:
        resolved = await self.resolve(raw_obis, vendor_scope=vendor_scope)
        if resolved.is_err:
            return False
        return resolved.unwrap().is_diagnostic_sentinel

    def invalidate_cache(self) -> None:
        self._cache.invalidate()


__all__ = [
    "DEFAULT_OBIS_CACHE_TTL_SECONDS",
    "CachedObisCatalogProvider",
]

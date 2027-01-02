"""Pure domain models, enums, and typed error codes for the OBIS Code Catalog."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import StrEnum

from energy.domain.models.ids import EnergyIdPrefix
from energy.domain.models.obis import INVALID_OBIS_CODE_ERROR, ObisCode
from seedwork import (
    UNSET,
    DomainError,
    Result,
    UnsetType,
    ValidationError,
    generate_id,
    require_aware_utc,
    resolve_unset,
)

MAX_OBIS_IMPORT_ROWS = 1000
STANDARD_VENDOR_SCOPE_LABEL = "standard"
OBIS_BUILTIN_ACTOR = "system:builtin"


class ObisCategory(StrEnum):
    """Operator-friendly high-level grouping for smart-meter OBIS registers."""

    ENERGY = "ENERGY"
    DEMAND = "DEMAND"
    POWER_QUALITY = "POWER_QUALITY"
    PROFILE = "PROFILE"
    DIAGNOSTIC = "DIAGNOSTIC"
    EVENT = "EVENT"


class ObisApplicableProfile(StrEnum):
    """Canonical HES profile names referenced by OBIS register applicability metadata."""

    INSTANTANEOUS_PROFILE = "INSTANTANEOUS_PROFILE"
    DAILY_LOAD_PROFILE = "DAILY_LOAD_PROFILE"
    DELTA_LOAD_PROFILE = "DELTA_LOAD_PROFILE"
    BILLING_PROFILE = "BILLING_PROFILE"


class ObisResolutionSource(StrEnum):
    """Which tier resolved an OBIS explanation for runtime or UI display."""

    DATABASE_VENDOR = "DATABASE_VENDOR"
    DATABASE_STANDARD = "DATABASE_STANDARD"
    BUILTIN_SEED = "BUILTIN_SEED"
    STRUCTURAL_DECODER = "STRUCTURAL_DECODER"


class ObisCatalogErrorCode(StrEnum):
    """Typed error codes for OBIS Code Catalog domain & admin CRUD operations."""

    INVALID_OBIS_CODE = INVALID_OBIS_CODE_ERROR
    INVALID_OBIS_DEFINITION = "INVALID_OBIS_DEFINITION"
    OBIS_CODE_ALREADY_EXISTS = "OBIS_CODE_ALREADY_EXISTS"
    OBIS_CODE_NOT_FOUND = "OBIS_CODE_NOT_FOUND"
    OBIS_BUILTIN_DELETE_FORBIDDEN = "OBIS_BUILTIN_DELETE_FORBIDDEN"
    OBIS_IMPORT_EMPTY = "OBIS_IMPORT_EMPTY"
    OBIS_IMPORT_LIMIT_EXCEEDED = "OBIS_IMPORT_LIMIT_EXCEEDED"
    OBIS_CATALOG_REPO_UNAVAILABLE = "OBIS_CATALOG_REPO_UNAVAILABLE"
    OBIS_CATALOG_PROVIDER_UNAVAILABLE = "OBIS_CATALOG_PROVIDER_UNAVAILABLE"


def _normalize_optional_text(value: str | None, *, max_len: int, lower: bool = False) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if lower:
        cleaned = cleaned.lower()
    if len(cleaned) > max_len:
        raise ValueError(f"Value exceeds maximum length of {max_len} characters.")
    return cleaned


def _normalize_profiles(profiles: Sequence[str]) -> tuple[str, ...]:
    seen: set[str] = set()
    normalized: list[str] = []
    for raw in profiles:
        cleaned = raw.strip().upper()
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            normalized.append(cleaned)
    return tuple(normalized)


@dataclass(frozen=True)
class ObisCodeDefinition:
    """Database-backed human-readable definition for one OBIS register code."""

    id: str
    obis_code_canonical: str
    obis_code_dotted: str
    vendor_scope: str | None
    display_name: str
    plain_english_description: str
    category: ObisCategory
    reading_kind: str | None
    unit: str
    unit_label: str
    tariff_tier: int
    applicable_profiles: tuple[str, ...]
    is_diagnostic_sentinel: bool
    is_builtin: bool
    is_active: bool
    created_by: str
    updated_by: str
    created_at_utc: datetime
    updated_at_utc: datetime

    @classmethod
    def create(
        cls,
        *,
        raw_obis_code: str,
        display_name: str,
        plain_english_description: str,
        category: ObisCategory,
        unit: str,
        unit_label: str,
        now_utc: datetime,
        actor: str,
        vendor_scope: str | None = None,
        reading_kind: str | None = None,
        tariff_tier: int | None = None,
        applicable_profiles: Sequence[str] = (),
        is_diagnostic_sentinel: bool = False,
        is_builtin: bool = False,
        is_active: bool = True,
        definition_id: str | None = None,
    ) -> Result[ObisCodeDefinition, DomainError]:
        parsed_res = ObisCode.parse(raw_obis_code)
        if parsed_res.is_err:
            return Result.fail(parsed_res.unwrap_err())
        parsed = parsed_res.unwrap()

        ts_err = require_aware_utc(now_utc, "now_utc")
        if ts_err is not None:
            return Result.fail(ts_err)

        clean_name = display_name.strip()
        clean_desc = plain_english_description.strip()
        clean_unit = unit.strip()
        clean_unit_label = unit_label.strip() or clean_unit
        clean_actor = actor.strip() or "system"
        if not clean_name or len(clean_name) > 160:
            return Result.fail(
                ValidationError(
                    code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                    message="display_name must be between 1 and 160 characters.",
                    remediation_hint="Provide a concise human-readable register name.",
                )
            )
        if not clean_desc or len(clean_desc) > 2000:
            return Result.fail(
                ValidationError(
                    code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                    message="plain_english_description must be between 1 and 2000 characters.",
                    remediation_hint="Provide a plain-English explanation of what the register measures.",
                )
            )
        if not clean_unit or len(clean_unit) > 32:
            return Result.fail(
                ValidationError(
                    code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                    message="unit must be between 1 and 32 characters (use '1' for dimensionless).",
                    remediation_hint="Specify a valid engineering unit such as kWh, kW, V, A, Hz, min, or 1.",
                )
            )

        resolved_tier = parsed.tariff_tier if tariff_tier is None else tariff_tier
        if isinstance(resolved_tier, bool) or resolved_tier < 0 or resolved_tier > 255:
            return Result.fail(
                ValidationError(
                    code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                    message="tariff_tier must be an integer between 0 and 255.",
                    remediation_hint="Use 0 for total register or 1..8 for Time-of-Use tariff tiers.",
                )
            )

        try:
            clean_vendor = _normalize_optional_text(vendor_scope, max_len=64, lower=True)
            clean_kind = _normalize_optional_text(reading_kind, max_len=64, lower=False)
            if clean_kind is not None:
                clean_kind = clean_kind.upper()
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                    message=str(exc),
                    remediation_hint="Shorten vendor_scope or reading_kind to <= 64 characters.",
                )
            )

        utc_now_ts = now_utc.astimezone(UTC)
        return Result.ok(
            cls(
                id=(
                    definition_id.strip()
                    if definition_id and definition_id.strip()
                    else generate_id(EnergyIdPrefix.OBIS_CODE)
                ),
                obis_code_canonical=parsed.canonical,
                obis_code_dotted=parsed.dotted,
                vendor_scope=clean_vendor,
                display_name=clean_name,
                plain_english_description=clean_desc,
                category=category,
                reading_kind=clean_kind,
                unit=clean_unit,
                unit_label=clean_unit_label[:128],
                tariff_tier=resolved_tier,
                applicable_profiles=_normalize_profiles(applicable_profiles),
                is_diagnostic_sentinel=is_diagnostic_sentinel,
                is_builtin=is_builtin,
                is_active=is_active,
                created_by=clean_actor[:128],
                updated_by=clean_actor[:128],
                created_at_utc=utc_now_ts,
                updated_at_utc=utc_now_ts,
            )
        )

    def with_updates(
        self,
        *,
        now_utc: datetime,
        actor: str,
        display_name: str | UnsetType = UNSET,
        plain_english_description: str | UnsetType = UNSET,
        category: ObisCategory | UnsetType = UNSET,
        reading_kind: str | UnsetType | None = UNSET,
        unit: str | UnsetType = UNSET,
        unit_label: str | UnsetType = UNSET,
        tariff_tier: int | UnsetType = UNSET,
        applicable_profiles: Sequence[str] | UnsetType = UNSET,
        is_diagnostic_sentinel: bool | UnsetType = UNSET,
        is_active: bool | UnsetType = UNSET,
    ) -> Result[ObisCodeDefinition, DomainError]:
        """Apply partial updates using ``seedwork.UNSET`` vs. explicit ``None``."""
        next_profiles = (
            self.applicable_profiles
            if isinstance(applicable_profiles, UnsetType)
            else _normalize_profiles(applicable_profiles)
        )
        validated = ObisCodeDefinition.create(
            raw_obis_code=self.obis_code_canonical,
            display_name=resolve_unset(display_name, self.display_name),
            plain_english_description=resolve_unset(
                plain_english_description, self.plain_english_description
            ),
            category=resolve_unset(category, self.category),
            unit=resolve_unset(unit, self.unit),
            unit_label=resolve_unset(unit_label, self.unit_label),
            now_utc=now_utc,
            actor=actor,
            vendor_scope=self.vendor_scope,
            reading_kind=resolve_unset(reading_kind, self.reading_kind),
            tariff_tier=resolve_unset(tariff_tier, self.tariff_tier),
            applicable_profiles=next_profiles,
            is_diagnostic_sentinel=resolve_unset(
                is_diagnostic_sentinel, self.is_diagnostic_sentinel
            ),
            is_builtin=self.is_builtin,
            is_active=resolve_unset(is_active, self.is_active),
            definition_id=self.id,
        )
        if validated.is_err:
            return validated
        return Result.ok(
            replace(
                validated.unwrap(),
                created_by=self.created_by,
                created_at_utc=self.created_at_utc,
            )
        )


@dataclass(frozen=True)
class ObisExplanation:
    """Resolved human-readable OBIS explanation returned to mappers and Cockpit UI."""

    obis_code_canonical: str
    obis_code_dotted: str
    display_name: str
    plain_english_description: str
    category: ObisCategory
    reading_kind: str | None
    unit: str
    unit_label: str
    tariff_tier: int
    applicable_profiles: tuple[str, ...]
    is_diagnostic_sentinel: bool
    vendor_scope: str | None
    resolution_source: ObisResolutionSource


__all__ = [
    "MAX_OBIS_IMPORT_ROWS",
    "OBIS_BUILTIN_ACTOR",
    "STANDARD_VENDOR_SCOPE_LABEL",
    "ObisApplicableProfile",
    "ObisCatalogErrorCode",
    "ObisCategory",
    "ObisCodeDefinition",
    "ObisExplanation",
    "ObisResolutionSource",
]

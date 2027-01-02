"""Tier-1 built-in electric AMI OBIS catalog (original Integrena plain-English descriptions)."""

from __future__ import annotations

from datetime import UTC, datetime

from energy.domain.models._obis_seed_static import (
    ALL_OBIS_PROFILES,
    BILLING_DAILY_PROFILES,
    BILLING_PROFILES,
    STATIC_OBIS_SEED_SPECS,
    SeedSpec,
)
from energy.domain.models.meter_reading import ReadingKind
from energy.domain.models.obis_catalog import (
    OBIS_BUILTIN_ACTOR,
    ObisCategory,
    ObisCodeDefinition,
)

_SEED_TIMESTAMP_UTC = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)


def _materialize(spec: SeedSpec) -> ObisCodeDefinition:
    res = ObisCodeDefinition.create(
        raw_obis_code=spec.code,
        display_name=spec.display_name,
        plain_english_description=spec.description,
        category=spec.category,
        unit=spec.unit,
        unit_label=spec.unit_label,
        now_utc=_SEED_TIMESTAMP_UTC,
        actor=OBIS_BUILTIN_ACTOR,
        reading_kind=spec.reading_kind.value if spec.reading_kind is not None else None,
        tariff_tier=spec.tariff_tier,
        applicable_profiles=spec.profiles,
        is_diagnostic_sentinel=spec.is_sentinel,
        is_builtin=True,
        is_active=True,
        definition_id=f"ig_obis_seed_{spec.key}",
    )
    if res.is_err:
        raise ValueError(f"Invalid built-in OBIS seed '{spec.code}': {res.unwrap_err().message}")
    return res.unwrap()


def build_builtin_obis_definitions() -> tuple[ObisCodeDefinition, ...]:
    """Construct the Tier-1 built-in electric AMI OBIS catalog (64 core registers)."""
    specs: list[SeedSpec] = []
    for tier in range(9):
        is_total = tier == 0
        suffix = "" if is_total else f" (Tariff {tier})"
        desc = (
            "across all time-of-use periods since meter installation"
            if is_total
            else f"during Time-of-Use tariff slab {tier}"
        )
        specs.extend(
            (
                SeedSpec(
                    f"act_imp_t{tier}",
                    f"1.0.1.8.{tier}.255",
                    f"{'Total ' if is_total else ''}Electricity Imported{suffix}",
                    f"Cumulative active electricity delivered from the grid to the meter {desc}, used for customer energy billing.",
                    ObisCategory.ENERGY,
                    "kWh",
                    "Kilowatt-hours (Active Energy)",
                    ReadingKind.ACTIVE_ENERGY_IMPORT,
                    tier,
                    ALL_OBIS_PROFILES if is_total else BILLING_PROFILES,
                ),
                SeedSpec(
                    f"app_imp_t{tier}",
                    f"1.0.9.8.{tier}.255",
                    f"{'Total ' if is_total else ''}Apparent Energy Imported{suffix}",
                    f"Combined active and reactive electricity drawn from the grid {desc}, commonly used for commercial and industrial billing.",
                    ObisCategory.ENERGY,
                    "kVAh",
                    "Kilovolt-ampere-hours (Apparent Energy)",
                    ReadingKind.APPARENT_ENERGY_IMPORT,
                    tier,
                    BILLING_DAILY_PROFILES if is_total else BILLING_PROFILES,
                ),
                SeedSpec(
                    f"md_act_t{tier}",
                    f"1.0.1.6.{tier}.255",
                    f"Peak Active Power Demand{suffix}",
                    f"Highest average active power draw recorded {desc}; its capture timestamp marks when the peak occurred.",
                    ObisCategory.DEMAND,
                    "kW",
                    "Kilowatts (Active Power Demand)",
                    ReadingKind.MAX_DEMAND_ACTIVE,
                    tier,
                    BILLING_PROFILES,
                ),
                SeedSpec(
                    f"md_app_t{tier}",
                    f"1.0.9.6.{tier}.255",
                    f"Peak Apparent Power Demand{suffix}",
                    f"Highest average apparent power draw recorded {desc}; its capture timestamp marks when the peak occurred.",
                    ObisCategory.DEMAND,
                    "kVA",
                    "Kilovolt-amperes (Apparent Demand)",
                    ReadingKind.MAX_DEMAND_APPARENT,
                    tier,
                    BILLING_PROFILES,
                ),
            )
        )
    specs.extend(STATIC_OBIS_SEED_SPECS)
    return tuple(_materialize(spec) for spec in specs)


BUILTIN_OBIS_DEFINITIONS: tuple[ObisCodeDefinition, ...] = build_builtin_obis_definitions()

__all__ = ["BUILTIN_OBIS_DEFINITIONS", "build_builtin_obis_definitions"]

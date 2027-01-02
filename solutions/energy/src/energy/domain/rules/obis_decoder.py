"""Tier-2 pure structural A.B.C.D.E.F OBIS fallback decoder (plain-English hints)."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from energy.domain.models.obis import ObisCode
from energy.domain.models.obis_catalog import (
    ObisCategory,
    ObisExplanation,
    ObisResolutionSource,
)
from seedwork import DomainError, Result

_MEDIUM_LABELS: Mapping[int, str] = MappingProxyType(
    {
        0: "Abstract / Device",
        1: "Electricity",
        4: "Heat Cost Allocator",
        5: "Cooling",
        6: "Heat",
        7: "Gas",
        8: "Cold Water",
        9: "Hot Water",
    }
)

_ELECTRIC_QUANTITY_META: Mapping[int, tuple[str, ObisCategory, str, str]] = MappingProxyType(
    {
        1: ("Active Power / Energy Import", ObisCategory.ENERGY, "kWh", "Kilowatt-hours"),
        2: ("Active Power / Energy Export", ObisCategory.ENERGY, "kWh", "Kilowatt-hours"),
        3: ("Reactive Power / Energy Import", ObisCategory.ENERGY, "kvarh", "Kilovar-hours"),
        4: ("Reactive Power / Energy Export", ObisCategory.ENERGY, "kvarh", "Kilovar-hours"),
        5: ("Reactive Quadrant 1", ObisCategory.ENERGY, "kvarh", "Kilovar-hours"),
        6: ("Reactive Quadrant 2", ObisCategory.ENERGY, "kvarh", "Kilovar-hours"),
        7: ("Reactive Quadrant 3", ObisCategory.ENERGY, "kvarh", "Kilovar-hours"),
        8: ("Reactive Quadrant 4", ObisCategory.ENERGY, "kvarh", "Kilovar-hours"),
        9: ("Apparent Power / Energy Import", ObisCategory.ENERGY, "kVAh", "Kilovolt-ampere-hours"),
        10: (
            "Apparent Power / Energy Export",
            ObisCategory.ENERGY,
            "kVAh",
            "Kilovolt-ampere-hours",
        ),
        11: ("Line Current", ObisCategory.POWER_QUALITY, "A", "Amperes"),
        12: ("Line Voltage", ObisCategory.POWER_QUALITY, "V", "Volts"),
        13: ("Power Factor", ObisCategory.POWER_QUALITY, "1", "Ratio (Dimensionless)"),
        14: ("Grid Frequency", ObisCategory.POWER_QUALITY, "Hz", "Hertz"),
        31: ("Phase L1 Current", ObisCategory.POWER_QUALITY, "A", "Amperes"),
        32: ("Phase L1 Voltage", ObisCategory.POWER_QUALITY, "V", "Volts"),
        51: ("Phase L2 Current", ObisCategory.POWER_QUALITY, "A", "Amperes"),
        52: ("Phase L2 Voltage", ObisCategory.POWER_QUALITY, "V", "Volts"),
        71: ("Phase L3 Current", ObisCategory.POWER_QUALITY, "A", "Amperes"),
        72: ("Phase L3 Voltage", ObisCategory.POWER_QUALITY, "V", "Volts"),
        94: ("Country / Utility Specific Object", ObisCategory.DIAGNOSTIC, "1", "Custom"),
        96: ("Device Service / Status Object", ObisCategory.DIAGNOSTIC, "1", "Status"),
        98: ("Billing Profile Data", ObisCategory.PROFILE, "1", "Profile"),
        99: ("Load Survey Profile Data", ObisCategory.PROFILE, "1", "Profile"),
    }
)

_CALCULATION_LABELS: Mapping[int, tuple[str, ObisCategory | None]] = MappingProxyType(
    {
        0: ("Billing Period Average", None),
        2: ("Cumulative Maximum", ObisCategory.DEMAND),
        4: ("Current Demand Average", ObisCategory.DEMAND),
        5: ("Last Demand Average", ObisCategory.DEMAND),
        6: ("Peak Maximum Demand", ObisCategory.DEMAND),
        7: ("Instantaneous", None),
        8: ("Cumulative Total", ObisCategory.ENERGY),
        9: ("Cumulative Delta", ObisCategory.ENERGY),
        29: ("Interval Delta", ObisCategory.ENERGY),
    }
)


def decode_obis_structurally(
    raw_or_code: str | ObisCode,
) -> Result[ObisExplanation, DomainError]:
    """Decode any valid 6-octet OBIS code into a plain-English fallback explanation."""
    code: ObisCode
    if isinstance(raw_or_code, ObisCode):
        code = raw_or_code
    else:
        parsed_res = ObisCode.parse(raw_or_code)
        if parsed_res.is_err:
            return Result.fail(parsed_res.unwrap_err())
        code = parsed_res.unwrap()

    if code.dotted == "255.255.255.255.255.255":
        return Result.ok(
            ObisExplanation(
                obis_code_canonical=code.canonical,
                obis_code_dotted=code.dotted,
                display_name="Vendor Diagnostic Sentinel",
                plain_english_description=(
                    "Vendor placeholder diagnostic sentinel register; typically excluded from "
                    "standard customer billing payloads."
                ),
                category=ObisCategory.DIAGNOSTIC,
                reading_kind=None,
                unit="1",
                unit_label="Diagnostic Flag",
                tariff_tier=code.tariff_tier,
                applicable_profiles=(),
                is_diagnostic_sentinel=True,
                vendor_scope=None,
                resolution_source=ObisResolutionSource.STRUCTURAL_DECODER,
            )
        )

    medium_label = _MEDIUM_LABELS.get(code.medium, f"Medium {code.medium}")
    qty_label, base_cat, unit, unit_label = _ELECTRIC_QUANTITY_META.get(
        code.measure,
        (f"Register Group C={code.measure}", ObisCategory.DIAGNOSTIC, "1", "Unitless"),
    )
    calc_label, calc_cat = _CALCULATION_LABELS.get(
        code.measure_type, (f"Type D={code.measure_type}", None)
    )
    resolved_cat = (
        calc_cat if (calc_cat is not None and base_cat is ObisCategory.ENERGY) else base_cat
    )
    if resolved_cat is ObisCategory.DEMAND and unit == "kWh":
        unit, unit_label = "kW", "Kilowatts"
    elif resolved_cat is ObisCategory.DEMAND and unit == "kVAh":
        unit, unit_label = "kVA", "Kilovolt-amperes"

    tier_suffix = "" if code.tariff_tier == 0 else f" (Tariff {code.tariff_tier})"
    billing_suffix = (
        "" if code.billing_period == 255 else f", Billing Period F={code.billing_period}"
    )
    display_name = f"{calc_label} {qty_label}{tier_suffix}"
    plain_english = (
        f"Auto-decoded {medium_label.lower()} register ({code.dotted}): "
        f"{calc_label.lower()} measurement for {qty_label.lower()}"
        f"{'' if code.tariff_tier == 0 else f' on tariff tier {code.tariff_tier}'}"
        f"{billing_suffix}. Register this code in the OBIS Catalog for a custom utility label."
    )
    return Result.ok(
        ObisExplanation(
            obis_code_canonical=code.canonical,
            obis_code_dotted=code.dotted,
            display_name=display_name[:160],
            plain_english_description=plain_english,
            category=resolved_cat,
            reading_kind=None,
            unit=unit,
            unit_label=unit_label,
            tariff_tier=code.tariff_tier,
            applicable_profiles=(),
            is_diagnostic_sentinel=False,
            vendor_scope=None,
            resolution_source=ObisResolutionSource.STRUCTURAL_DECODER,
        )
    )


__all__ = ["decode_obis_structurally"]

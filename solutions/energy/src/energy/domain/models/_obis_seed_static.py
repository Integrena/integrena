"""Declarative static Tier-1 OBIS seed rows (reactive, power quality, profile objects, sentinel)."""

from __future__ import annotations

from dataclasses import dataclass

from energy.domain.models.meter_reading import ReadingKind
from energy.domain.models.obis_catalog import ObisApplicableProfile, ObisCategory

INSTANT_PROFILES = (ObisApplicableProfile.INSTANTANEOUS_PROFILE.value,)
DAILY_PROFILES = (ObisApplicableProfile.DAILY_LOAD_PROFILE.value,)
DELTA_PROFILES = (ObisApplicableProfile.DELTA_LOAD_PROFILE.value,)
BILLING_PROFILES = (ObisApplicableProfile.BILLING_PROFILE.value,)
BILLING_DAILY_PROFILES = (
    ObisApplicableProfile.BILLING_PROFILE.value,
    ObisApplicableProfile.DAILY_LOAD_PROFILE.value,
)
INSTANT_BILLING_PROFILES = (
    ObisApplicableProfile.INSTANTANEOUS_PROFILE.value,
    ObisApplicableProfile.BILLING_PROFILE.value,
)
ALL_OBIS_PROFILES = tuple(p.value for p in ObisApplicableProfile)


@dataclass(frozen=True)
class SeedSpec:
    """Declarative specification for one built-in OBIS catalog definition."""

    key: str
    code: str
    display_name: str
    description: str
    category: ObisCategory
    unit: str
    unit_label: str
    reading_kind: ReadingKind | None = None
    tariff_tier: int | None = None
    profiles: tuple[str, ...] = ()
    is_sentinel: bool = False


STATIC_OBIS_SEED_SPECS: tuple[SeedSpec, ...] = (
    SeedSpec(
        "act_exp_t0",
        "1.0.2.8.0.255",
        "Total Electricity Exported",
        "Total electricity sent back into the utility grid by a solar or net-metered customer since installation.",
        ObisCategory.ENERGY,
        "kWh",
        "Kilowatt-hours (Exported Energy)",
        ReadingKind.ACTIVE_ENERGY_EXPORT,
        profiles=BILLING_DAILY_PROFILES,
    ),
    SeedSpec(
        "app_exp_t0",
        "1.0.10.8.0.255",
        "Total Apparent Energy Exported",
        "Cumulative apparent energy exported back into the grid.",
        ObisCategory.ENERGY,
        "kVAh",
        "Kilovolt-ampere-hours (Exported Apparent)",
        ReadingKind.ACTIVE_ENERGY_EXPORT,
        profiles=BILLING_DAILY_PROFILES,
    ),
    SeedSpec(
        "delta_act_imp",
        "1.0.1.29.0.255",
        "Interval Active Energy Consumed",
        "Active electricity consumed during a single load-survey interval (for example, one 15-minute or 30-minute block).",
        ObisCategory.ENERGY,
        "kWh",
        "Kilowatt-hours (Interval Delta)",
        ReadingKind.ACTIVE_ENERGY_IMPORT,
        profiles=DELTA_PROFILES,
    ),
    SeedSpec(
        "delta_act_exp",
        "1.0.2.29.0.255",
        "Interval Active Energy Exported",
        "Active electricity exported to the grid during one load-survey interval.",
        ObisCategory.ENERGY,
        "kWh",
        "Kilowatt-hours (Interval Export Delta)",
        ReadingKind.ACTIVE_ENERGY_EXPORT,
        profiles=DELTA_PROFILES,
    ),
    SeedSpec(
        "delta_app_imp",
        "1.0.9.29.0.255",
        "Interval Apparent Energy Consumed",
        "Apparent electricity drawn during a single load-survey interval.",
        ObisCategory.ENERGY,
        "kVAh",
        "Kilovolt-ampere-hours (Interval Delta)",
        ReadingKind.APPARENT_ENERGY_IMPORT,
        profiles=DELTA_PROFILES,
    ),
    SeedSpec(
        "react_q1",
        "1.0.5.8.0.255",
        "Reactive Energy (Quadrant 1 — Inductive Import)",
        "Cumulative inductive reactive energy measured while importing power.",
        ObisCategory.ENERGY,
        "kvarh",
        "Kilovar-hours (Reactive Energy)",
        ReadingKind.REACTIVE_ENERGY_Q1_Q4,
        profiles=BILLING_DAILY_PROFILES,
    ),
    SeedSpec(
        "react_q2",
        "1.0.6.8.0.255",
        "Reactive Energy (Quadrant 2 — Capacitive Export)",
        "Cumulative capacitive reactive energy measured while exporting power.",
        ObisCategory.ENERGY,
        "kvarh",
        "Kilovar-hours (Reactive Energy)",
        ReadingKind.REACTIVE_ENERGY_Q1_Q4,
        profiles=BILLING_DAILY_PROFILES,
    ),
    SeedSpec(
        "react_q3",
        "1.0.7.8.0.255",
        "Reactive Energy (Quadrant 3 — Inductive Export)",
        "Cumulative inductive reactive energy measured while exporting power.",
        ObisCategory.ENERGY,
        "kvarh",
        "Kilovar-hours (Reactive Energy)",
        ReadingKind.REACTIVE_ENERGY_Q1_Q4,
        profiles=BILLING_DAILY_PROFILES,
    ),
    SeedSpec(
        "react_q4",
        "1.0.8.8.0.255",
        "Reactive Energy (Quadrant 4 — Capacitive Import)",
        "Cumulative capacitive reactive energy measured while importing power.",
        ObisCategory.ENERGY,
        "kvarh",
        "Kilovar-hours (Reactive Energy)",
        ReadingKind.REACTIVE_ENERGY_Q1_Q4,
        profiles=BILLING_DAILY_PROFILES,
    ),
    SeedSpec(
        "pf_avg",
        "1.0.13.0.0.255",
        "Average Power Factor",
        "Efficiency ratio between 0 and 1 showing how effectively supplied electricity is converted into useful work.",
        ObisCategory.POWER_QUALITY,
        "1",
        "Ratio (Dimensionless)",
        ReadingKind.POWER_FACTOR,
        profiles=INSTANT_BILLING_PROFILES,
    ),
    SeedSpec(
        "pf_inst",
        "1.0.13.7.0.255",
        "Instantaneous Power Factor",
        "Live power-factor efficiency ratio measured right now at the meter.",
        ObisCategory.POWER_QUALITY,
        "1",
        "Ratio (Dimensionless)",
        ReadingKind.POWER_FACTOR,
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "volt_inst",
        "1.0.12.7.0.255",
        "Instantaneous Line Voltage",
        "Live electrical voltage currently measured across the supply line.",
        ObisCategory.POWER_QUALITY,
        "V",
        "Volts (Electrical Potential)",
        ReadingKind.VOLTAGE_AVG,
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "volt_l1",
        "1.0.32.7.0.255",
        "Phase L1 Voltage",
        "Live voltage measured on Phase 1 (R-phase) of the service supply.",
        ObisCategory.POWER_QUALITY,
        "V",
        "Volts",
        ReadingKind.VOLTAGE_AVG,
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "volt_l2",
        "1.0.52.7.0.255",
        "Phase L2 Voltage",
        "Live voltage measured on Phase 2 (Y-phase) of a three-phase supply.",
        ObisCategory.POWER_QUALITY,
        "V",
        "Volts",
        ReadingKind.VOLTAGE_AVG,
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "volt_l3",
        "1.0.72.7.0.255",
        "Phase L3 Voltage",
        "Live voltage measured on Phase 3 (B-phase) of a three-phase supply.",
        ObisCategory.POWER_QUALITY,
        "V",
        "Volts",
        ReadingKind.VOLTAGE_AVG,
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "curr_inst",
        "1.0.11.7.0.255",
        "Instantaneous Line Current",
        "Live electrical current flowing through the meter right now.",
        ObisCategory.POWER_QUALITY,
        "A",
        "Amperes (Electrical Current)",
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "curr_l1",
        "1.0.31.7.0.255",
        "Phase L1 Current",
        "Live electrical current flowing on Phase 1 (R-phase).",
        ObisCategory.POWER_QUALITY,
        "A",
        "Amperes",
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "curr_l2",
        "1.0.51.7.0.255",
        "Phase L2 Current",
        "Live electrical current flowing on Phase 2 (Y-phase).",
        ObisCategory.POWER_QUALITY,
        "A",
        "Amperes",
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "curr_l3",
        "1.0.71.7.0.255",
        "Phase L3 Current",
        "Live electrical current flowing on Phase 3 (B-phase).",
        ObisCategory.POWER_QUALITY,
        "A",
        "Amperes",
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "freq_inst",
        "1.0.14.7.0.255",
        "Supply Grid Frequency",
        "Live alternating-current frequency of the grid supply (normally 50 Hz or 60 Hz).",
        ObisCategory.POWER_QUALITY,
        "Hz",
        "Hertz (Frequency)",
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "pwr_act_inst",
        "1.0.1.7.0.255",
        "Instantaneous Active Power",
        "Live rate of active electricity consumption at the moment of reading.",
        ObisCategory.DEMAND,
        "kW",
        "Kilowatts (Instantaneous Power)",
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "pwr_app_inst",
        "1.0.9.7.0.255",
        "Instantaneous Apparent Power",
        "Live total apparent power load at the moment of reading.",
        ObisCategory.DEMAND,
        "kVA",
        "Kilovolt-amperes (Apparent Power)",
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "power_on_dur",
        "0.0.94.91.13.255",
        "Cumulative Power-On Duration",
        "Total minutes the smart meter has been powered on and operational.",
        ObisCategory.DIAGNOSTIC,
        "min",
        "Minutes (Duration)",
        ReadingKind.POWER_ON_DURATION,
        profiles=BILLING_PROFILES,
    ),
    SeedSpec(
        "prof_instant",
        "1.0.94.91.0.255",
        "Instantaneous Profile Object",
        "Meter profile container holding live instantaneous electrical measurements.",
        ObisCategory.PROFILE,
        "1",
        "Profile Container",
        profiles=INSTANT_PROFILES,
    ),
    SeedSpec(
        "prof_daily",
        "1.0.99.2.0.255",
        "Daily Load Profile Object",
        "Meter profile container storing midnight daily cumulative energy snapshots.",
        ObisCategory.PROFILE,
        "1",
        "Profile Container",
        profiles=DAILY_PROFILES,
    ),
    SeedSpec(
        "prof_delta",
        "1.0.99.1.0.255",
        "Delta Load Profile Object",
        "Meter profile container storing periodic interval consumption deltas (e.g., 15-minute blocks).",
        ObisCategory.PROFILE,
        "1",
        "Profile Container",
        profiles=DELTA_PROFILES,
    ),
    SeedSpec(
        "prof_billing",
        "1.0.98.1.0.255",
        "Billing Profile Object",
        "Meter profile container holding end-of-month billing cycle registers and peak demand.",
        ObisCategory.PROFILE,
        "1",
        "Profile Container",
        profiles=BILLING_PROFILES,
    ),
    SeedSpec(
        "vendor_sentinel",
        "255.255.255.255.255.255",
        "Vendor Diagnostic Sentinel",
        "Placeholder register emitted by some Head-End Systems for internal diagnostics; excluded from outbound billing payloads by default.",
        ObisCategory.DIAGNOSTIC,
        "1",
        "Diagnostic Flag",
        ReadingKind.VENDOR_DIAGNOSTIC,
        profiles=ALL_OBIS_PROFILES,
        is_sentinel=True,
    ),
)

__all__ = [
    "ALL_OBIS_PROFILES",
    "BILLING_DAILY_PROFILES",
    "BILLING_PROFILES",
    "STATIC_OBIS_SEED_SPECS",
    "SeedSpec",
]

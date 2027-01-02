"""Pure unit tests for the Tier-2 structural A.B.C.D.E.F OBIS fallback decoder."""

from __future__ import annotations

import pytest

from energy.domain.models import ObisCategory, ObisCode, ObisResolutionSource
from energy.domain.rules import decode_obis_structurally


@pytest.mark.unit
def test_decode_obis_structurally_active_energy_tariff_billing_period() -> None:
    parsed = ObisCode.parse("1.0.1.8.3.1").unwrap()
    explained = decode_obis_structurally(parsed).unwrap()
    assert explained.resolution_source is ObisResolutionSource.STRUCTURAL_DECODER
    assert explained.category is ObisCategory.ENERGY
    assert explained.unit == "kWh"
    assert explained.tariff_tier == 3
    assert "Tariff 3" in explained.display_name
    assert "Billing Period F=1" in explained.plain_english_description
    assert explained.is_diagnostic_sentinel is False


@pytest.mark.unit
def test_decode_obis_structurally_max_demand_register() -> None:
    parsed = ObisCode.parse("1-0:1.6.0*255").unwrap()
    explained = decode_obis_structurally(parsed).unwrap()
    assert explained.category is ObisCategory.DEMAND
    assert explained.unit == "kW"
    assert "Maximum Demand" in explained.display_name


@pytest.mark.unit
def test_decode_obis_structurally_instantaneous_voltage() -> None:
    parsed = ObisCode.parse("1.0.32.7.0.255").unwrap()
    explained = decode_obis_structurally(parsed).unwrap()
    assert explained.category is ObisCategory.POWER_QUALITY
    assert explained.unit == "V"
    assert "Phase L1 Voltage" in explained.display_name


@pytest.mark.unit
def test_decode_obis_structurally_interval_delta_register() -> None:
    parsed = ObisCode.parse("1.0.2.29.0.255").unwrap()
    explained = decode_obis_structurally(parsed).unwrap()
    assert explained.category is ObisCategory.ENERGY
    assert explained.unit == "kWh"
    assert "Interval Delta" in explained.display_name


@pytest.mark.unit
def test_decode_obis_structurally_vendor_sentinel() -> None:
    parsed = ObisCode.parse("255.255.255.255.255.255").unwrap()
    explained = decode_obis_structurally(parsed).unwrap()
    assert explained.category is ObisCategory.DIAGNOSTIC
    assert explained.is_diagnostic_sentinel is True


@pytest.mark.unit
def test_decode_obis_structurally_unknown_vendor_register() -> None:
    parsed = ObisCode.parse("0.0.96.1.10.255").unwrap()
    explained = decode_obis_structurally(parsed).unwrap()
    assert explained.category is ObisCategory.DIAGNOSTIC
    assert explained.unit == "1"
    assert "0.0.96.1.10.255" in explained.plain_english_description

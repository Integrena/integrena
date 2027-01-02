"""Pure Layer-1 domain unit tests for OBIS dual-format parsing, catalog entity, and Tier-1 seed."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from energy.domain.models import (
    BUILTIN_OBIS_DEFINITIONS,
    INVALID_OBIS_CODE_ERROR,
    ObisCatalogErrorCode,
    ObisCategory,
    ObisCode,
    ObisCodeDefinition,
)

_T0 = datetime(2026, 6, 1, 10, 0, 0, tzinfo=UTC)
_T1 = _T0 + timedelta(minutes=15)


@pytest.mark.unit
def test_obis_code_parse_supports_dash_colon_dotted_formats() -> None:
    dash = ObisCode.parse("1-0:1.8.0*255").unwrap()
    dotted = ObisCode.parse("1.0.1.8.0.255").unwrap()
    assert dash == dotted
    assert dash.canonical == "1-0:1.8.0*255"
    assert dash.dotted == "1.0.1.8.0.255"
    assert dash.tariff_tier == 0


@pytest.mark.unit
@pytest.mark.parametrize(
    "raw",
    [
        "",
        "not-an-obis",
        "1.0.1.8.0",
        "1.0.1.8.0.256",
        "256-0:1.8.0*255",
        "1-0:1.8.-1*255",
    ],
)
def test_obis_code_parse_rejects_malformed_or_out_of_range(raw: str) -> None:
    res = ObisCode.parse(raw)
    assert res.is_err
    assert res.unwrap_err().code == INVALID_OBIS_CODE_ERROR


@pytest.mark.unit
def test_obis_code_definition_create_normalizes_fields() -> None:
    res = ObisCodeDefinition.create(
        raw_obis_code="1.0.1.8.2.255",
        display_name="  Tariff 2 Energy  ",
        plain_english_description="  Consumed during off-peak window.  ",
        category=ObisCategory.ENERGY,
        unit=" kWh ",
        unit_label=" Kilowatt-hours ",
        now_utc=_T0,
        actor="admin@utility.local",
        vendor_scope=" ZONOS ",
        reading_kind="active_energy_import",
        applicable_profiles=("billing_profile", "BILLING_PROFILE", "daily_load_profile"),
    )
    assert res.is_ok
    defn = res.unwrap()
    assert defn.id.startswith("ig_obis_")
    assert defn.obis_code_canonical == "1-0:1.8.2*255"
    assert defn.obis_code_dotted == "1.0.1.8.2.255"
    assert defn.vendor_scope == "zonos"
    assert defn.reading_kind == "ACTIVE_ENERGY_IMPORT"
    assert defn.tariff_tier == 2
    assert defn.applicable_profiles == ("BILLING_PROFILE", "DAILY_LOAD_PROFILE")


@pytest.mark.unit
def test_obis_code_definition_with_updates_honors_unset_semantics() -> None:
    created = ObisCodeDefinition.create(
        raw_obis_code="1.0.1.8.0.255",
        display_name="Original Name",
        plain_english_description="Original explanation.",
        category=ObisCategory.ENERGY,
        unit="kWh",
        unit_label="Kilowatt-hours",
        now_utc=_T0,
        actor="creator@utility.local",
        reading_kind="ACTIVE_ENERGY_IMPORT",
        applicable_profiles=("BILLING_PROFILE",),
        is_builtin=True,
    ).unwrap()

    updated = created.with_updates(
        now_utc=_T1,
        actor="editor@utility.local",
        display_name="Updated Name",
        reading_kind=None,
        is_active=False,
    ).unwrap()
    assert updated.id == created.id
    assert updated.display_name == "Updated Name"
    assert updated.plain_english_description == "Original explanation."
    assert updated.reading_kind is None
    assert updated.is_active is False
    assert updated.is_builtin is True
    assert updated.created_by == "creator@utility.local"
    assert updated.created_at_utc == _T0
    assert updated.updated_by == "editor@utility.local"
    assert updated.updated_at_utc == _T1


@pytest.mark.unit
def test_obis_code_definition_rejects_blank_display_name() -> None:
    res = ObisCodeDefinition.create(
        raw_obis_code="1.0.1.8.0.255",
        display_name="   ",
        plain_english_description="Valid desc",
        category=ObisCategory.ENERGY,
        unit="kWh",
        unit_label="kWh",
        now_utc=_T0,
        actor="admin",
    )
    assert res.is_err
    assert res.unwrap_err().code == ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value


@pytest.mark.unit
def test_obis_code_definition_rejects_out_of_range_tariff_tier() -> None:
    res = ObisCodeDefinition.create(
        raw_obis_code="1.0.1.8.0.255",
        display_name="Valid",
        plain_english_description="Valid desc",
        category=ObisCategory.ENERGY,
        unit="kWh",
        unit_label="kWh",
        now_utc=_T0,
        actor="admin",
        tariff_tier=300,
    )
    assert res.is_err
    assert res.unwrap_err().code == ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value


@pytest.mark.unit
def test_builtin_obis_seed_invariants() -> None:
    assert len(BUILTIN_OBIS_DEFINITIONS) >= 60
    ids = {item.id for item in BUILTIN_OBIS_DEFINITIONS}
    keys = {(item.obis_code_canonical, item.vendor_scope) for item in BUILTIN_OBIS_DEFINITIONS}
    assert len(ids) == len(BUILTIN_OBIS_DEFINITIONS)
    assert len(keys) == len(BUILTIN_OBIS_DEFINITIONS)
    sentinel = next(
        item
        for item in BUILTIN_OBIS_DEFINITIONS
        if item.obis_code_dotted == "255.255.255.255.255.255"
    )
    assert sentinel.is_diagnostic_sentinel is True
    assert sentinel.is_builtin is True

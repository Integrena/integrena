"""SRP unit test verifying OBIS_CATALOG_SLICE declarative registration on Energy ModuleManifest."""

from __future__ import annotations

import pytest

from energy.domain.entity_specs_obis import OBIS_CODES_SPEC
from energy.manifest import build_module


@pytest.mark.unit
def test_energy_manifest_registers_obis_catalog_entity_spec() -> None:
    manifest = build_module()
    spec_keys = {spec.entity_key for spec in manifest.entity_table_specs}
    assert OBIS_CODES_SPEC.entity_key in spec_keys
    assert OBIS_CODES_SPEC.connection_scoped is False
    extra_fields = {f.key for f in OBIS_CODES_SPEC.extra_serialized_fields}
    assert "applicable_profiles" in extra_fields


@pytest.mark.unit
def test_energy_manifest_registers_obis_catalog_endpoints() -> None:
    manifest = build_module()
    endpoint_modules = {ep.handler.module_path for ep in manifest.api_endpoints}
    assert "energy.use_cases.obis_catalog.endpoints" in endpoint_modules

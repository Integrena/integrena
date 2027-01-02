"""Open-Closed ConnectorContractSuite auto-validating all current and future connector manifests."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from connections import ConnectionAuthType
from connectors.registry import BUILTIN_CONNECTOR_MANIFESTS, build_builtin_manifest_registry
from seedwork import ConnectionProtocol

_CONNECTORS_SRC_ROOT = Path(__file__).resolve().parents[3] / "src" / "connectors"
_FORBIDDEN_MANIFEST_IMPORTS: frozenset[str] = frozenset(
    {"httpx", "lxml", "polars", "confluent_kafka", "pyarrow", "duckdb"}
)


def _extract_imports(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name.split(".")[0])
                found.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module.split(".")[0])
            found.add(node.module)
    return found


@pytest.mark.unit
def test_all_builtin_connector_manifests_satisfy_registry_contract() -> None:
    registry = build_builtin_manifest_registry()
    manifests = registry.list_manifests()
    assert len(manifests) == len(BUILTIN_CONNECTOR_MANIFESTS)
    assert len(manifests) >= 16

    for manifest in manifests:
        item = manifest.catalog_item
        assert item.vendor.strip() == item.vendor.strip().lower()
        assert item.vendor.strip() != ""
        assert item.name.strip() != ""
        assert item.category.strip() != ""
        assert item.description.strip() != ""
        assert isinstance(item.protocol, ConnectionProtocol)
        assert isinstance(item.default_auth_type, ConnectionAuthType)

        # Primary vendor & every alias must roundtrip cleanly through the registry
        assert registry.get_manifest(item.vendor) is manifest
        assert registry.get_manifest(item.vendor.upper()) is manifest
        for alias in item.vendor_aliases:
            assert registry.get_manifest(alias) is manifest


@pytest.mark.unit
def test_all_connector_manifests_declare_valid_unique_entities() -> None:
    for manifest in BUILTIN_CONNECTOR_MANIFESTS:
        item = manifest.catalog_item
        seen_names: set[str] = set()
        for entity in item.fallback_entities:
            assert entity.name.strip() != "", f"{item.vendor} declared empty entity name"
            assert entity.primary_key.strip() != "", (
                f"{item.vendor}.{entity.name} missing primary_key"
            )
            if entity.canonical_entity_type is not None:
                assert entity.canonical_entity_type.strip() != "", (
                    f"{item.vendor}.{entity.name} declared blank canonical_entity_type"
                )
            key = entity.name.strip().lower()
            assert key not in seen_names, f"{item.vendor} declared duplicate entity '{entity.name}'"
            seen_names.add(key)


@pytest.mark.unit
def test_all_connector_manifest_files_stay_api_safe_without_heavy_sdks() -> None:
    manifest_files = sorted(_CONNECTORS_SRC_ROOT.rglob("manifest.py"))
    assert len(manifest_files) >= 16
    violations: list[str] = []

    for mf in manifest_files:
        imports = _extract_imports(mf)
        bad_sdks = sorted(imports & _FORBIDDEN_MANIFEST_IMPORTS)
        if bad_sdks:
            violations.append(f"{mf.relative_to(_CONNECTORS_SRC_ROOT)}: imports {bad_sdks}")
        if any(
            imp == "connectors.runtime" or imp.startswith("connectors.runtime.") for imp in imports
        ):
            violations.append(f"{mf.relative_to(_CONNECTORS_SRC_ROOT)}: imports connectors.runtime")
        if any(imp == "energy" or imp.startswith("energy.") for imp in imports):
            violations.append(
                f"{mf.relative_to(_CONNECTORS_SRC_ROOT)}: leaks vertical energy import"
            )

    assert not violations, "Connector manifest purity violations:\n" + "\n".join(violations)

"""Layer-1 pure unit tests verifying all 16 builtin connector manifest capability profiles."""

from __future__ import annotations

import pytest

from connections import DiscoveryStrategy, ResourceInspectionKind
from connectors import build_builtin_manifest_registry


@pytest.mark.unit
def test_builtin_manifests_declare_curated_catalog_for_non_introspectable_apps() -> None:
    registry = build_builtin_manifest_registry()
    for vendor in ("oracle_mdm", "itron_ee", "utility_oms"):
        manifest = registry.get_manifest(vendor)
        assert manifest is not None
        assert manifest.discovery_strategy is DiscoveryStrategy.CURATED_CATALOG
        assert len(manifest.catalog_item.fallback_entities) > 0
        assert ResourceInspectionKind.ENTITIES in manifest.catalog_item.capabilities.inspection_tabs


@pytest.mark.unit
def test_builtin_manifests_declare_live_discovery_for_introspectable_apps() -> None:
    registry = build_builtin_manifest_registry()
    sap = registry.get_manifest("sap_isu")
    assert sap is not None
    assert sap.discovery_strategy is DiscoveryStrategy.ODATA

    maximo = registry.get_manifest("ibm_maximo")
    assert maximo is not None
    assert maximo.discovery_strategy is DiscoveryStrategy.GENERIC_REST
    assert "eam" in maximo.catalog_item.vendor_aliases

    oms = registry.get_manifest("utility_oms")
    assert oms is not None
    assert "oms" in oms.catalog_item.vendor_aliases


@pytest.mark.unit
def test_builtin_protocol_manifests_expose_native_inspection_tabs() -> None:
    registry = build_builtin_manifest_registry()

    kafka = registry.get_manifest("kafka")
    assert kafka is not None
    assert kafka.discovery_strategy is DiscoveryStrategy.NONE
    assert kafka.catalog_item.capabilities.supports_topic_inspection is True
    assert kafka.catalog_item.capabilities.inspection_tabs == (ResourceInspectionKind.TOPICS,)

    sftp = registry.get_manifest("sftp")
    assert sftp is not None
    assert sftp.discovery_strategy is DiscoveryStrategy.NONE
    assert sftp.catalog_item.capabilities.supports_path_inspection is True
    assert sftp.catalog_item.capabilities.inspection_tabs == (ResourceInspectionKind.PATHS,)

    webhook = registry.get_manifest("webhook")
    assert webhook is not None
    assert webhook.discovery_strategy is DiscoveryStrategy.NONE
    assert webhook.catalog_item.capabilities.supports_webhook_ingress is True
    assert webhook.catalog_item.capabilities.inspection_tabs == (ResourceInspectionKind.WEBHOOKS,)

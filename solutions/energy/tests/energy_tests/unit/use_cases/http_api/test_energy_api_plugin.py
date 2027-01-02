"""SRP unit tests for Energy ModuleManifest, ApiModuleSpec, and composed ApiModuleCatalog."""

from __future__ import annotations

import pytest

from connectors import build_builtin_manifest_registry
from energy.domain.catalog import ENERGY_WORKFLOW_CATALOG
from energy.domain.policies.remote_disconnect import ENERGY_REMOTE_DISCONNECT_POLICY_TYPE
from energy.manifest import ENERGY_API_ENDPOINTS, ENERGY_MODULE_NAME, build_module
from runtime import (
    ModuleManifest,
    load_module_manifests,
)
from runtime.api import ApiModuleSpec, compose_api_module_catalog, resolve_api_modules


@pytest.mark.unit
def test_energy_module_manifest_loads_via_entry_point() -> None:
    manifest = build_module()
    assert isinstance(manifest, ModuleManifest)
    assert manifest.name == ENERGY_MODULE_NAME == "energy"
    expected_endpoint_count = len(ENERGY_API_ENDPOINTS)
    assert manifest.api_routers == ()
    assert len(manifest.api_endpoints) == expected_endpoint_count
    assert manifest.api_providers_factory is not None
    assert len(manifest.entity_table_specs) == 14
    assert len(manifest.orphan_check_rules) == 5
    assert len(manifest.workflow_classes) >= 1
    assert len(manifest.activity_registrations) >= 1
    assert manifest.migrations_dir is not None and manifest.migrations_dir.is_dir()

    loaded = load_module_manifests(("energy",))
    assert len(loaded) == 1
    assert loaded[0].name == "energy"

    api_modules = resolve_api_modules(loaded)
    assert len(api_modules) == 1
    assert isinstance(api_modules[0], ApiModuleSpec)
    assert api_modules[0].name == "energy"
    assert len(api_modules[0].routers) == 1
    assert len(api_modules[0].routers[0].routes) == expected_endpoint_count


@pytest.mark.unit
def test_energy_module_manifest_composes_full_api_catalog() -> None:
    catalog = compose_api_module_catalog((build_module(),))
    assert catalog.module_names == ("energy",)
    assert len(catalog.connector_catalog) == len(build_builtin_manifest_registry().list_manifests())
    manifest = build_module()
    expected_workflow_count = len(ENERGY_WORKFLOW_CATALOG) + (
        1 if manifest.correlation_expiry_handlers else 0
    )
    assert len(catalog.workflow_catalog) == expected_workflow_count
    assert "energy.OutageEscalationSweepWorkflow" in catalog.non_pii_workflow_types
    assert "energy.OutageBatchWorkflow" not in catalog.non_pii_workflow_types
    assert "energy.RemoteDisconnectWorkflow" not in catalog.non_pii_workflow_types
    assert "energy.RemoteDisconnectWorkflow" in catalog.webhook_command_workflows
    assert "energy.RemoteDisconnectResponseWorkflow" in catalog.webhook_command_workflows
    assert catalog.policy_type_registry.get(ENERGY_REMOTE_DISCONNECT_POLICY_TYPE) is not None
    assert catalog.discovery_catalog.normalize_canonical_entity_type("meter_asset") == "METER_ASSET"
    assert len(catalog.pipeline_specs) == 3
    assert catalog.default_replay_workflow_name == "energy.ReplayWorkflow"
    assert catalog.default_connection_sync_workflow_name == "platform.ConnectionEntitySyncWorkflow"
    assert catalog.api_title == "Integrena Energy Operations Cockpit API"
    assert {"HES", "MDM", "OMS", "GENERIC"} <= catalog.allowed_connection_categories
    assert "METER_ASSET" in catalog.supported_canonical_entity_types

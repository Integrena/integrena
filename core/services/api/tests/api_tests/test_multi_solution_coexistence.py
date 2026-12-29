"""Multi-solution coexistence tests proving Layer-1 mounts independent modules cleanly."""

from __future__ import annotations

import pytest
from fastapi import APIRouter
from fastapi.testclient import TestClient

from api import ApiRuntime, create_app
from authz import CapabilityDescriptor
from config import RuntimeSettings
from runtime.api import ApiModuleSpec, compose_api_module_catalog
from runtime.manifest import EntityDefinition, ModuleManifest
from temporal import WorkflowCatalogEntryDto, WorkflowTaskQueue, WorkflowTriggerKind
from temporal.index.testing import InMemoryWorkflowIndex

from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness
from ._workflow_test_fakes import StubWorkflowOps


def _alpha_manifest() -> ModuleManifest:
    return ModuleManifest(
        name="module_alpha",
        display_title="Alpha Solution",
        entities=(
            EntityDefinition(
                entity_key="alpha_item",
                canonical_type="ALPHA_ITEM",
                label="Alpha Item",
                table_name="alpha_items",
            ),
        ),
        capability_descriptors=(
            CapabilityDescriptor(
                code="alpha:items:read",
                display_name="Read Alpha Items",
                description="Read Alpha records.",
            ),
        ),
        workflows=(
            WorkflowCatalogEntryDto(
                workflow_type="alpha.SyncWorkflow",
                display_name="Alpha Sync",
                trigger_kind=WorkflowTriggerKind.SCHEDULED,
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                description="Synchronizes Alpha items.",
                tags=("alpha",),
            ),
        ),
    )


def _beta_manifest() -> ModuleManifest:
    return ModuleManifest(
        name="module_beta",
        display_title="Beta Solution",
        entities=(
            EntityDefinition(
                entity_key="beta_asset",
                canonical_type="BETA_ASSET",
                label="Beta Asset",
                table_name="beta_assets",
            ),
        ),
        capability_descriptors=(
            CapabilityDescriptor(
                code="beta:assets:read",
                display_name="Read Beta Assets",
                description="Read Beta records.",
            ),
        ),
        workflows=(
            WorkflowCatalogEntryDto(
                workflow_type="beta.DispatchWorkflow",
                display_name="Beta Dispatch",
                trigger_kind=WorkflowTriggerKind.MANUAL,
                task_queue=WorkflowTaskQueue.CRITICAL.value,
                description="Dispatches Beta operations.",
                tags=("beta",),
            ),
        ),
    )


@pytest.mark.unit
def test_multi_solution_manifests_coexist_without_route_or_catalog_collisions() -> None:
    harness = OidcTestHarness()
    alpha_router = APIRouter(prefix="/api/v1/alpha", tags=["alpha"])
    beta_router = APIRouter(prefix="/api/v1/beta", tags=["beta"])

    @alpha_router.get("/ping")
    async def _alpha_ping() -> dict[str, str]:
        return {"module": "alpha"}

    @beta_router.get("/ping")
    async def _beta_ping() -> dict[str, str]:
        return {"module": "beta"}

    app = create_app(
        settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
            workflow_ops=StubWorkflowOps(),
            workflow_index=InMemoryWorkflowIndex(),
        ),
        manifests=(_alpha_manifest(), _beta_manifest()),
        api_modules=(
            ApiModuleSpec(name="module_alpha", routers=(alpha_router,)),
            ApiModuleSpec(name="module_beta", routers=(beta_router,)),
        ),
    )
    client = TestClient(app)
    assert client.get("/api/v1/alpha/ping").json() == {"module": "alpha"}
    assert client.get("/api/v1/beta/ping").json() == {"module": "beta"}

    catalog = app.state.api_host.resolved_module_catalog()
    assert catalog.module_names == ("module_alpha", "module_beta")
    assert {e.entity_key for e in catalog.entities} == {"alpha_item", "beta_asset"}
    assert set(catalog.capability_catalog.keys()) >= {
        "alpha:items:read",
        "beta:assets:read",
    }

    wf_resp = client.get(
        "/api/v1/workflows/catalog",
        headers={"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"},
    )
    assert wf_resp.status_code == 200
    wf_types = {item["workflow_type"] for item in wf_resp.json()["items"]}
    assert wf_types == {"alpha.SyncWorkflow", "beta.DispatchWorkflow"}


@pytest.mark.unit
def test_compose_api_module_catalog_rejects_duplicate_entity_keys_across_solutions() -> None:
    alpha = _alpha_manifest()
    colliding = ModuleManifest(
        name="module_conflict",
        display_title="Conflicting Solution",
        entities=alpha.entities,
    )
    with pytest.raises(ValueError, match=r"Duplicate entity_key|already registered|alpha_item"):
        compose_api_module_catalog((alpha, colliding))

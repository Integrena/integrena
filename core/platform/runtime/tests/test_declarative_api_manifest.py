"""Pure unit tests for declarative ModuleManifest.api_routers and entity auto-derivation."""

from __future__ import annotations

from types import MappingProxyType

import pytest
from fastapi import APIRouter

from config import RuntimeSettings
from http_api.module_extensions import ApiHostContext
from runtime import CallableRef, EntityDefinition, ModuleManifest
from runtime.api import resolve_api_modules
from runtime.entity_specs import (
    ColumnDataType,
    EntityColumnSpec,
    EntityTableSpec,
    PiiMaskStrategy,
)
from runtime.read_model_contracts import ModuleProviderContext, ModuleReadModelProviders

_SAMPLE_ROUTER = APIRouter(prefix="/api/v1/demo")


@_SAMPLE_ROUTER.get("/ping")
async def _ping() -> dict[str, str]:
    return {"status": "ok"}


def _build_demo_providers(_ctx: ModuleProviderContext) -> ModuleReadModelProviders:
    return ModuleReadModelProviders(module_state=MappingProxyType({"demo": "active"}))


@pytest.mark.unit
def test_resolve_api_modules_synthesizes_declarative_routers() -> None:
    manifest = ModuleManifest(
        name="demo",
        api_routers=(CallableRef(__name__, "_SAMPLE_ROUTER"),),
        api_providers_factory=CallableRef(__name__, "_build_demo_providers"),
    )
    specs = resolve_api_modules((manifest,))
    assert len(specs) == 1
    assert specs[0].name == "demo"
    assert specs[0].routers == (_SAMPLE_ROUTER,)
    assert specs[0].build_extensions is not None
    ext = specs[0].build_extensions(
        ApiHostContext(settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}))
    )
    assert ext.module_state == {"demo": "active"}


@pytest.mark.unit
def test_module_manifest_auto_derives_entities_from_table_specs() -> None:
    scoped_spec = EntityTableSpec(
        entity_key="widgets",
        label="Widgets",
        canonical_entity_type="WIDGET",
        primary_key="widget_code",
        table_name="widgets",
        connection_scoped=True,
        columns=(
            EntityColumnSpec("widget_code", "Code", ColumnDataType.STRING, primary=True),
            EntityColumnSpec(
                "owner_email",
                "Owner Email",
                ColumnDataType.STRING,
                pii=True,
                pii_mask=PiiMaskStrategy.EMAIL,
            ),
        ),
    )
    unscoped_spec = EntityTableSpec(
        entity_key="widget_events",
        label="Widget Events",
        canonical_entity_type="WIDGET_EVENT",
        primary_key="event_id",
        table_name="widget_events",
        connection_scoped=False,
        columns=(EntityColumnSpec("event_id", "Event ID", ColumnDataType.STRING, primary=True),),
    )
    manifest = ModuleManifest(
        name="demo",
        entity_table_specs=(scoped_spec, unscoped_spec),
    )
    assert len(manifest.entities) == 1
    derived = manifest.entities[0]
    assert derived.entity_key == "widgets"
    assert derived.canonical_type == "WIDGET"
    assert derived.pii_columns == frozenset({"owner_email"})


@pytest.mark.unit
def test_module_manifest_rejects_dual_entities_declaration() -> None:
    spec = EntityTableSpec(
        entity_key="widgets",
        label="Widgets",
        canonical_entity_type="WIDGET",
        primary_key="widget_code",
        table_name="widgets",
        columns=(EntityColumnSpec("widget_code", "Code", ColumnDataType.STRING, primary=True),),
    )
    with pytest.raises(ValueError, match="not both"):
        ModuleManifest(
            name="demo",
            entities=(
                EntityDefinition(
                    entity_key="widgets",
                    canonical_type="WIDGET",
                    label="Widgets",
                    table_name="widgets",
                ),
            ),
            entity_table_specs=(spec,),
        )

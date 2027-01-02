"""Focused SRP unit tests for PlatformEntityCatalogService spec validation and fail-closed PII audit."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import pytest

from audit import PlatformAuditAction
from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from energy.domain.entity_specs import ENERGY_ENTITY_TABLE_SPECS
from energy.domain.models import EnergyEntity
from http_api import (
    AuthenticatedOperator,
    EntityRecordsFilterDto,
    GenericEntityStorePort,
    OrphanCheckItemDto,
    PiiVisibilityMode,
    PlatformEntityCatalogService,
)
from runtime.entity_specs import (
    ColumnDataType,
    EntityColumnSpec,
    EntityStorageTier,
    EntityTableSpec,
    OrphanCheckRule,
)
from seedwork import OpsPage

from ._energy_fakes import InMemoryEnergyOpsStore, InMemoryPlatformOpsStore
from ._energy_fakes._entity_store_fake import InMemoryEnergyGenericEntityStore


def _operator(subject: str = "usr_pii_viewer") -> AuthenticatedOperator:
    return AuthenticatedOperator(
        subject=subject,
        org_unit_id="opco_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=("admin",),
        ),
        client_ip="127.0.0.1",
        roles=("admin",),
    )


def _make_spec(
    *,
    entity_key: str,
    canonical_entity_type: str,
    connection_scoped: bool = True,
    pii_protected: bool = False,
    explorer_visible: bool = True,
) -> EntityTableSpec:
    return EntityTableSpec(
        entity_key=entity_key,
        label=entity_key.title(),
        canonical_entity_type=canonical_entity_type,
        primary_key="id",
        table_name=entity_key,
        storage_tier=EntityStorageTier.POSTGRES,
        pii_protected=pii_protected,
        connection_scoped=connection_scoped,
        explorer_visible=explorer_visible,
        columns=(EntityColumnSpec("id", "ID", ColumnDataType.STRING, primary=True),),
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_entity_catalog_hides_non_explorer_specs_from_list() -> None:
    visible = _make_spec(
        entity_key="meter_events",
        canonical_entity_type="METER_EVENT",
        connection_scoped=False,
        explorer_visible=True,
    )
    hidden = _make_spec(
        entity_key="device_commands",
        canonical_entity_type="DEVICE_COMMAND",
        connection_scoped=False,
        explorer_visible=False,
    )
    svc = PlatformEntityCatalogService(specs=(visible, hidden))
    listed = (await svc.list_entities()).unwrap()
    assert [entry.spec.entity_key for entry in listed] == ["meter_events"]
    assert svc.resolve_entity_descriptor("device_commands") is not None


@pytest.mark.unit
def test_entity_catalog_rejects_duplicate_entity_key() -> None:
    s1 = _make_spec(entity_key="consumers", canonical_entity_type=EnergyEntity.CONSUMER.value)
    s2 = _make_spec(entity_key="consumers", canonical_entity_type=EnergyEntity.PREMISE.value)
    with pytest.raises(ValueError, match="Duplicate EntityTableSpec entity_key"):
        PlatformEntityCatalogService(specs=(s1, s2))


@pytest.mark.unit
def test_entity_catalog_allows_multiple_unscoped_entities() -> None:
    s1 = _make_spec(
        entity_key="meter_events",
        canonical_entity_type="METER_EVENT",
        connection_scoped=False,
    )
    s2 = _make_spec(
        entity_key="device_commands",
        canonical_entity_type="DEVICE_COMMAND",
        connection_scoped=False,
    )
    svc = PlatformEntityCatalogService(specs=(s1, s2))
    assert svc.resolve_entity_descriptor("meter_events") is not None
    assert svc.resolve_entity_descriptor("device_commands") is not None


@pytest.mark.unit
def test_entity_catalog_rejects_duplicate_canonical_type() -> None:
    s1 = _make_spec(entity_key="consumers", canonical_entity_type=EnergyEntity.CONSUMER.value)
    s2 = _make_spec(entity_key="premises", canonical_entity_type=EnergyEntity.CONSUMER.value)
    with pytest.raises(ValueError, match="canonical_entity_type"):
        PlatformEntityCatalogService(specs=(s1, s2))


@pytest.mark.unit
def test_energy_entity_table_specs_register_all_11_canonical_entities() -> None:
    svc = PlatformEntityCatalogService(specs=ENERGY_ENTITY_TABLE_SPECS)
    assert len(ENERGY_ENTITY_TABLE_SPECS) == 11
    assert svc.resolve_entity_descriptor("consumers") is not None
    assert svc.resolve_entity_descriptor("  CONSUMERS  ") is not None
    assert svc.resolve_entity_descriptor("nonexistent_entity") is None


@pytest.mark.unit
@pytest.mark.asyncio
async def test_entity_catalog_blocks_unmasked_pii_list_before_database_read() -> None:
    class _SpyStore(GenericEntityStorePort):
        def __init__(self) -> None:
            self.list_calls = 0

        async def count_entities(self, specs: Sequence[EntityTableSpec]) -> Mapping[str, int]:
            return {s.entity_key: 0 for s in specs}

        async def list_rows(
            self,
            spec: EntityTableSpec,
            *,
            query: str | None,
            connection_id: str | None,
            status: str | None,
            extra_filters: Mapping[str, str],
            limit: int,
            offset: int,
        ) -> OpsPage[Mapping[str, object]]:
            _ = (spec, query, connection_id, status, extra_filters, limit, offset)
            self.list_calls += 1
            return OpsPage(items=(), total_count=0)

        async def get_row_by_id(
            self, spec: EntityTableSpec, *, record_id: str
        ) -> Mapping[str, object] | None:
            _ = (spec, record_id)
            raise AssertionError("DB detail read must not execute when operator is None")

        async def run_orphan_checks(
            self, rules: Sequence[OrphanCheckRule]
        ) -> tuple[OrphanCheckItemDto, ...]:
            _ = rules
            return ()

    store = _SpyStore()
    svc = PlatformEntityCatalogService(
        specs=(
            _make_spec(
                entity_key="consumers",
                canonical_entity_type=EnergyEntity.CONSUMER.value,
                pii_protected=True,
            ),
        ),
        entity_store=store,
        audit_store=InMemoryPlatformOpsStore(),
    )
    list_res = await svc.list_entity_records(
        EntityRecordsFilterDto(entity_key="consumers", visibility_mode=PiiVisibilityMode.UNMASKED),
        operator=None,
    )
    assert list_res.is_err
    assert list_res.unwrap_err().code == "PII_AUDIT_OPERATOR_REQUIRED"
    assert store.list_calls == 0

    detail_res = await svc.get_entity_record_detail(
        entity_key="consumers",
        record_id="rec-1",
        visibility_mode=PiiVisibilityMode.UNMASKED,
        operator=None,
    )
    assert detail_res.is_err
    assert detail_res.unwrap_err().code == "PII_AUDIT_OPERATOR_REQUIRED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_device_commands_unmasked_list_rejects_missing_operator() -> None:
    svc = PlatformEntityCatalogService(
        specs=ENERGY_ENTITY_TABLE_SPECS,
        entity_store=InMemoryEnergyGenericEntityStore(InMemoryEnergyOpsStore()),
        audit_store=InMemoryPlatformOpsStore(),
    )

    unauth_res = await svc.list_entity_records(
        EntityRecordsFilterDto(
            entity_key="device_commands",
            visibility_mode=PiiVisibilityMode.UNMASKED,
        ),
        operator=None,
    )
    assert unauth_res.is_err
    assert unauth_res.unwrap_err().code == "PII_AUDIT_OPERATOR_REQUIRED"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_device_commands_unmasked_list_audits_empty_page() -> None:
    platform_store = InMemoryPlatformOpsStore()
    svc = PlatformEntityCatalogService(
        specs=ENERGY_ENTITY_TABLE_SPECS,
        entity_store=InMemoryEnergyGenericEntityStore(InMemoryEnergyOpsStore()),
        audit_store=platform_store,
    )

    ok_res = await svc.list_entity_records(
        EntityRecordsFilterDto(
            entity_key="device_commands",
            visibility_mode=PiiVisibilityMode.UNMASKED,
        ),
        operator=_operator("usr_audit_dc"),
    )
    assert ok_res.is_ok
    assert ok_res.unwrap().total_count == 0
    assert any(
        entry.action == PlatformAuditAction.PII_RECORD_VIEW.value
        and entry.resource_type == "data:device_commands"
        and entry.resource_id == "*list"
        for entry in platform_store.audit_entries
    )

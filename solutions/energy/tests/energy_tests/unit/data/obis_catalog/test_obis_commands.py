"""SRP unit tests for OBIS catalog single-item CRUD commands (create, update, delete)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from energy.data.obis_catalog.commands import (
    CreateObisCodeCommand,
    CreateObisCodeUseCase,
    DeleteObisCodeCommand,
    DeleteObisCodeUseCase,
    UpdateObisCodeCommand,
    UpdateObisCodeUseCase,
)
from energy.data.repositories import CachedObisCatalogProvider
from energy.domain.models import (
    OBIS_BUILTIN_ACTOR,
    EnergyAuditAction,
    ObisCatalogErrorCode,
    ObisCategory,
    ObisCodeDefinition,
    ObisResolutionSource,
)
from http_api import AuthenticatedOperator

from ...use_cases.http_api._energy_fakes import InMemoryPlatformOpsStore
from ._fakes import InMemoryObisCatalogRepo

_T0 = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
_OPERATOR = AuthenticatedOperator(
    subject="operator@utility.local",
    org_unit_id="opco_root",
    actor_type=ActorType.HUMAN,
    decision=AuthzDecision(
        effect=AuthzEffect.ALLOW,
        reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
        effective_role_ids=("ops_operator", "ops_replay_admin"),
    ),
    email="operator@utility.local",
    client_ip="10.0.0.5",
)


def _sample_definition(*, is_builtin: bool = False) -> ObisCodeDefinition:
    return ObisCodeDefinition.create(
        raw_obis_code="1.0.33.7.0.255",
        display_name="Phase L1 Power Factor",
        plain_english_description="Live power factor on phase 1.",
        category=ObisCategory.POWER_QUALITY,
        unit="1",
        unit_label="Ratio",
        now_utc=_T0,
        actor=OBIS_BUILTIN_ACTOR if is_builtin else "admin@utility.local",
        reading_kind="POWER_FACTOR",
        is_builtin=is_builtin,
    ).unwrap()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_create_obis_code_persists_invalidates_cache_records_audit() -> None:
    repo = InMemoryObisCatalogRepo()
    ops = InMemoryPlatformOpsStore()
    provider = CachedObisCatalogProvider(repo=repo, ttl_seconds=60.0, clock=lambda: _T0)
    _ = (await provider.resolve("1.0.1.8.0.255")).unwrap()

    created = (
        await CreateObisCodeUseCase(
            repo=repo, platform_ops_store=ops, provider=provider, clock=lambda: _T0
        ).execute(
            CreateObisCodeCommand(
                obis_code="1.0.1.8.0.255",
                vendor_scope="zonos",
                display_name="ZONOS Total Import",
                plain_english_description="Vendor override.",
                category=ObisCategory.ENERGY,
                unit="kWh",
                reason="Configure ZONOS billing wording",
            ),
            operator=_OPERATOR,
        )
    ).unwrap()

    assert created.vendor_scope == "zonos"
    resolved = (await provider.resolve("1.0.1.8.0.255", vendor_scope="zonos")).unwrap()
    assert resolved.resolution_source is ObisResolutionSource.DATABASE_VENDOR
    assert ops.audit_entries[0].action == EnergyAuditAction.OBIS_CODE_CREATE.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_create_obis_code_rejects_duplicate_without_phantom_audit() -> None:
    repo = InMemoryObisCatalogRepo([_sample_definition()])
    ops = InMemoryPlatformOpsStore()

    dup = await CreateObisCodeUseCase(repo=repo, platform_ops_store=ops).execute(
        CreateObisCodeCommand(
            obis_code="1-0:33.7.0*255",
            display_name="Duplicate",
            plain_english_description="Duplicate description.",
            category=ObisCategory.POWER_QUALITY,
            unit="1",
            reason="Attempt duplicate creation",
        ),
        operator=_OPERATOR,
    )
    assert dup.is_err
    assert dup.unwrap_err().code == ObisCatalogErrorCode.OBIS_CODE_ALREADY_EXISTS.value
    assert len(ops.audit_entries) == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_update_obis_code_preserves_unset_fields_records_audit() -> None:
    existing = _sample_definition()
    repo = InMemoryObisCatalogRepo([existing])
    ops = InMemoryPlatformOpsStore()

    updated = (
        await UpdateObisCodeUseCase(repo=repo, platform_ops_store=ops, clock=lambda: _T0).execute(
            UpdateObisCodeCommand(
                definition_id=existing.id,
                display_name="Phase L1 PF Revised",
                reading_kind=None,
                reason="Clarify operator label",
            ),
            operator=_OPERATOR,
        )
    ).unwrap()

    assert updated.display_name == "Phase L1 PF Revised"
    assert updated.reading_kind is None
    assert updated.plain_english_description == existing.plain_english_description
    assert ops.audit_entries[0].action == EnergyAuditAction.OBIS_CODE_UPDATE.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_update_obis_code_returns_not_found_for_missing_id() -> None:
    repo = InMemoryObisCatalogRepo()
    ops = InMemoryPlatformOpsStore()

    res = await UpdateObisCodeUseCase(repo=repo, platform_ops_store=ops).execute(
        UpdateObisCodeCommand(
            definition_id="ig_obis_missing",
            display_name="Does Not Exist",
            reason="Attempt missing update",
        ),
        operator=_OPERATOR,
    )
    assert res.is_err
    assert res.unwrap_err().code == ObisCatalogErrorCode.OBIS_CODE_NOT_FOUND.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_delete_obis_code_removes_custom_entry_records_audit() -> None:
    existing = _sample_definition(is_builtin=False)
    repo = InMemoryObisCatalogRepo([existing])
    ops = InMemoryPlatformOpsStore()

    deleted = (
        await DeleteObisCodeUseCase(repo=repo, platform_ops_store=ops, clock=lambda: _T0).execute(
            DeleteObisCodeCommand(definition_id=existing.id, reason="Retire custom register"),
            operator=_OPERATOR,
        )
    ).unwrap()

    assert deleted is True
    assert existing.id not in repo.items
    assert ops.audit_entries[0].action == EnergyAuditAction.OBIS_CODE_DELETE.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_delete_obis_code_rejects_builtin_entry_with_conflict() -> None:
    builtin = _sample_definition(is_builtin=True)
    repo = InMemoryObisCatalogRepo([builtin])
    ops = InMemoryPlatformOpsStore()

    res = await DeleteObisCodeUseCase(repo=repo, platform_ops_store=ops).execute(
        DeleteObisCodeCommand(definition_id=builtin.id, reason="Attempt built-in removal"),
        operator=_OPERATOR,
    )
    assert res.is_err
    assert res.unwrap_err().code == ObisCatalogErrorCode.OBIS_BUILTIN_DELETE_FORBIDDEN.value
    assert len(ops.audit_entries) == 0

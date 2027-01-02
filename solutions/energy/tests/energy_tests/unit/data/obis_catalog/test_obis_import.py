"""SRP unit tests for OBIS catalog bulk CSV/JSON import use case."""

from __future__ import annotations

import pytest

from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from energy.data.obis_catalog.import_commands import (
    ImportExecutionMode,
    ImportObisCodeItem,
    ImportObisCodesCommand,
    ImportObisCodesUseCase,
)
from energy.domain.models import EnergyAuditAction, ObisCatalogErrorCode
from http_api import AuthenticatedOperator

from ...use_cases.http_api._energy_fakes import InMemoryPlatformOpsStore
from ._fakes import InMemoryObisCatalogRepo

_OPERATOR = AuthenticatedOperator(
    subject="operator@utility.local",
    org_unit_id="opco_root",
    actor_type=ActorType.HUMAN,
    decision=AuthzDecision(
        effect=AuthzEffect.ALLOW,
        reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
        effective_role_ids=("ops_operator",),
    ),
    email="operator@utility.local",
    client_ip="10.0.0.5",
)

_SAMPLE_CSV = (
    "obis_code,display_name,plain_english_description,category,unit,vendor_scope,applicable_profiles\n"
    "1.0.33.7.0.255,Phase L1 Power Factor,Live power factor on phase 1,POWER_QUALITY,1,bis_is15959,INSTANTANEOUS_PROFILE\n"
    "1.0.53.7.0.255,Phase L2 Power Factor,Live power factor on phase 2,POWER_QUALITY,1,bis_is15959,INSTANTANEOUS_PROFILE\n"
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_import_obis_csv_dry_run_previews_without_writing() -> None:
    repo = InMemoryObisCatalogRepo()
    ops = InMemoryPlatformOpsStore()
    res = (
        await ImportObisCodesUseCase(repo=repo, platform_ops_store=ops).execute(
            ImportObisCodesCommand(
                csv_text=_SAMPLE_CSV,
                mode=ImportExecutionMode.DRY_RUN,
                reason="Preview regional companion pack",
            ),
            operator=_OPERATOR,
        )
    ).unwrap()

    assert res.dry_run is True
    assert res.total_rows == 2
    assert res.created_count == 0
    assert len(repo.items) == 0
    assert len(ops.audit_entries) == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_import_obis_csv_commit_persists_records_audit() -> None:
    repo = InMemoryObisCatalogRepo()
    ops = InMemoryPlatformOpsStore()
    res = (
        await ImportObisCodesUseCase(repo=repo, platform_ops_store=ops).execute(
            ImportObisCodesCommand(
                csv_text=_SAMPLE_CSV,
                mode=ImportExecutionMode.COMMIT,
                reason="Commit regional companion pack",
            ),
            operator=_OPERATOR,
        )
    ).unwrap()

    assert res.dry_run is False
    assert res.created_count == 2
    assert len(repo.items) == 2
    assert ops.audit_entries[0].action == EnergyAuditAction.OBIS_CODE_IMPORT.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_import_obis_json_commit_upserts_items() -> None:
    repo = InMemoryObisCatalogRepo()
    ops = InMemoryPlatformOpsStore()
    item = ImportObisCodeItem(
        obis_code="1.0.33.7.0.255",
        display_name="Phase L1 PF",
        plain_english_description="Live phase 1 power factor.",
        category="POWER_QUALITY",
        unit="1",
    )
    res = (
        await ImportObisCodesUseCase(repo=repo, platform_ops_store=ops).execute(
            ImportObisCodesCommand(items=(item,), reason="Import JSON OBIS item"),
            operator=_OPERATOR,
        )
    ).unwrap()

    assert res.created_count == 1
    assert res.updated_count == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_import_obis_rejects_duplicate_within_batch() -> None:
    repo = InMemoryObisCatalogRepo()
    ops = InMemoryPlatformOpsStore()
    item = ImportObisCodeItem(
        obis_code="1.0.33.7.0.255",
        display_name="Phase L1 PF",
        plain_english_description="Live PF",
        category="POWER_QUALITY",
        unit="1",
    )
    res = await ImportObisCodesUseCase(repo=repo, platform_ops_store=ops).execute(
        ImportObisCodesCommand(items=(item, item), reason="Duplicate batch test"),
        operator=_OPERATOR,
    )
    assert res.is_err
    assert res.unwrap_err().code == ObisCatalogErrorCode.OBIS_CODE_ALREADY_EXISTS.value
    assert len(repo.items) == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_import_obis_rejects_unknown_category() -> None:
    repo = InMemoryObisCatalogRepo()
    ops = InMemoryPlatformOpsStore()
    item = ImportObisCodeItem(
        obis_code="1.0.33.7.0.255",
        display_name="Phase L1 PF",
        plain_english_description="Live PF",
        category="NOT_A_CATEGORY",
        unit="1",
    )
    res = await ImportObisCodesUseCase(repo=repo, platform_ops_store=ops).execute(
        ImportObisCodesCommand(items=(item,), reason="Invalid category test"),
        operator=_OPERATOR,
    )
    assert res.is_err
    assert res.unwrap_err().code == ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_import_obis_rejects_empty_payload() -> None:
    repo = InMemoryObisCatalogRepo()
    ops = InMemoryPlatformOpsStore()
    res = await ImportObisCodesUseCase(repo=repo, platform_ops_store=ops).execute(
        ImportObisCodesCommand(items=(), reason="Empty import test"),
        operator=_OPERATOR,
    )
    assert res.is_err
    assert res.unwrap_err().code == ObisCatalogErrorCode.OBIS_IMPORT_EMPTY.value

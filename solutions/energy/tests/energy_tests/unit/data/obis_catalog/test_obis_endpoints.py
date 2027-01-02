"""SRP FastAPI HTTP & AuthZ contract tests for the OBIS Code Catalog REST API endpoints."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from energy.data.repositories import CachedObisCatalogProvider
from energy.domain.models import (
    OBIS_BUILTIN_ACTOR,
    EnergyAuditAction,
    ObisCatalogErrorCode,
    ObisCategory,
    ObisCodeDefinition,
    ObisResolutionSource,
)

from ...use_cases.http_api._energy_fakes import (
    InMemoryPlatformOpsStore,
    OidcTestHarness,
    build_energy_test_app,
)
from ._fakes import InMemoryObisCatalogRepo

_T0 = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


def _sample_def(*, is_builtin: bool = False) -> ObisCodeDefinition:
    return ObisCodeDefinition.create(
        raw_obis_code="1.0.33.7.0.255",
        display_name="Phase L1 Power Factor",
        plain_english_description="Instantaneous power factor on phase 1.",
        category=ObisCategory.POWER_QUALITY,
        unit="1",
        unit_label="Ratio",
        now_utc=_T0,
        actor=OBIS_BUILTIN_ACTOR if is_builtin else "admin@utility.local",
        reading_kind="POWER_FACTOR",
        applicable_profiles=("INSTANTANEOUS_PROFILE",),
        is_builtin=is_builtin,
    ).unwrap()


def _build_obis_client(
    *,
    initial: tuple[ObisCodeDefinition, ...] = (),
    with_repo: bool = True,
) -> tuple[TestClient, OidcTestHarness, InMemoryPlatformOpsStore]:
    harness = OidcTestHarness()
    platform_store = InMemoryPlatformOpsStore()
    active_repo = InMemoryObisCatalogRepo(initial) if with_repo else None
    provider = CachedObisCatalogProvider(repo=active_repo) if with_repo else None
    app = build_energy_test_app(
        authz_runtime=harness.authz_runtime,
        platform_ops_store=platform_store,
        obis_catalog_repo=active_repo,
        obis_catalog_provider=provider,
    )
    return TestClient(app), harness, platform_store


@pytest.mark.unit
def test_obis_endpoints_reject_unauthenticated_request_with_401() -> None:
    client, _, _ = _build_obis_client()
    assert client.get("/api/v1/obis-codes").status_code == 401


@pytest.mark.unit
def test_obis_endpoints_forbid_viewer_from_creating_entry() -> None:
    client, harness, _ = _build_obis_client()
    viewer_tok = harness.mint_token("usr_viewer")
    res = client.post(
        "/api/v1/obis-codes",
        json={
            "obis_code": "1.0.33.7.0.255",
            "display_name": "Phase L1 Power Factor",
            "plain_english_description": "Live PF.",
            "category": "POWER_QUALITY",
            "unit": "1",
            "reason": "Viewer should be denied",
        },
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert res.status_code == 403


@pytest.mark.unit
def test_obis_endpoints_create_returns_201_records_audit() -> None:
    client, harness, platform_store = _build_obis_client()
    op_tok = harness.mint_token("usr_operator")
    res = client.post(
        "/api/v1/obis-codes",
        json={
            "obis_code": "1.0.33.7.0.255",
            "display_name": "Phase L1 Power Factor",
            "plain_english_description": "Instantaneous power factor on phase 1.",
            "category": "POWER_QUALITY",
            "unit": "1",
            "reason": "Add regional phase PF code",
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert res.status_code == 201
    body = res.json()
    assert body["obis_code_canonical"] == "1-0:33.7.0*255"
    assert body["obis_code_dotted"] == "1.0.33.7.0.255"
    assert platform_store.audit_entries[0].action == EnergyAuditAction.OBIS_CODE_CREATE.value


@pytest.mark.unit
def test_obis_endpoints_create_rejects_duplicate_with_409() -> None:
    client, harness, platform_store = _build_obis_client(initial=(_sample_def(),))
    op_tok = harness.mint_token("usr_operator")
    res = client.post(
        "/api/v1/obis-codes",
        json={
            "obis_code": "1-0:33.7.0*255",
            "display_name": "Duplicate",
            "plain_english_description": "Duplicate entry.",
            "category": "POWER_QUALITY",
            "unit": "1",
            "reason": "Trigger duplicate conflict",
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert res.status_code == 409
    assert len(platform_store.audit_entries) == 0


@pytest.mark.unit
def test_obis_endpoints_list_filters_entries_by_query_category() -> None:
    client, harness, _ = _build_obis_client(initial=(_sample_def(),))
    viewer_tok = harness.mint_token("usr_viewer")
    res = client.get(
        "/api/v1/obis-codes",
        params={"q": "33.7", "category": "POWER_QUALITY"},
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert res.status_code == 200
    assert res.json()["total_count"] == 1


@pytest.mark.unit
def test_obis_endpoints_get_by_id_returns_definition() -> None:
    defn = _sample_def()
    client, harness, _ = _build_obis_client(initial=(defn,))
    viewer_tok = harness.mint_token("usr_viewer")
    res = client.get(
        f"/api/v1/obis-codes/{defn.id}",
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert res.status_code == 200
    assert res.json()["display_name"] == "Phase L1 Power Factor"


@pytest.mark.unit
def test_obis_endpoints_explain_resolves_registered_code() -> None:
    client, harness, _ = _build_obis_client(initial=(_sample_def(),))
    viewer_tok = harness.mint_token("usr_viewer")
    res = client.get(
        "/api/v1/obis-codes/explain",
        params={"code": "1-0:33.7.0*255"},
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert res.status_code == 200
    assert res.json()["resolution_source"] == ObisResolutionSource.DATABASE_STANDARD.value


@pytest.mark.unit
def test_obis_endpoints_put_rejects_explicit_null_for_non_nullable_field() -> None:
    defn = _sample_def()
    client, harness, _ = _build_obis_client(initial=(defn,))
    op_tok = harness.mint_token("usr_operator")
    res = client.put(
        f"/api/v1/obis-codes/{defn.id}",
        json={"display_name": None, "reason": "Try nulling required field"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert res.status_code == 422


@pytest.mark.unit
def test_obis_endpoints_put_applies_partial_update_clears_reading_kind() -> None:
    defn = _sample_def()
    client, harness, platform_store = _build_obis_client(initial=(defn,))
    op_tok = harness.mint_token("usr_operator")
    res = client.put(
        f"/api/v1/obis-codes/{defn.id}",
        json={
            "display_name": "Phase L1 PF (Updated)",
            "reading_kind": None,
            "reason": "Clarify UI label",
        },
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert res.status_code == 200
    body = res.json()
    assert body["display_name"] == "Phase L1 PF (Updated)"
    assert body["reading_kind"] is None
    assert body["plain_english_description"] == defn.plain_english_description
    assert platform_store.audit_entries[0].action == EnergyAuditAction.OBIS_CODE_UPDATE.value


@pytest.mark.unit
def test_obis_endpoints_forbid_operator_from_deleting_entry() -> None:
    defn = _sample_def()
    client, harness, _ = _build_obis_client(initial=(defn,))
    op_tok = harness.mint_token("usr_operator")
    res = client.delete(
        f"/api/v1/obis-codes/{defn.id}",
        params={"reason": "Attempt delete as operator"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert res.status_code == 403


@pytest.mark.unit
def test_obis_endpoints_delete_removes_custom_entry_for_replay_admin() -> None:
    defn = _sample_def(is_builtin=False)
    client, harness, platform_store = _build_obis_client(initial=(defn,))
    admin_tok = harness.mint_token("usr_replay_admin")
    res = client.delete(
        f"/api/v1/obis-codes/{defn.id}",
        params={"reason": "Retire custom OBIS entry"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert res.status_code == 200
    assert res.json()["deleted"] is True
    assert platform_store.audit_entries[0].action == EnergyAuditAction.OBIS_CODE_DELETE.value


@pytest.mark.unit
def test_obis_endpoints_builtin_delete_returns_409() -> None:
    builtin = _sample_def(is_builtin=True)
    client, harness, _ = _build_obis_client(initial=(builtin,))
    admin_tok = harness.mint_token("usr_replay_admin")
    res = client.delete(
        f"/api/v1/obis-codes/{builtin.id}",
        params={"reason": "Try deleting built-in seed"},
        headers={"Authorization": f"Bearer {admin_tok}"},
    )
    assert res.status_code == 409
    assert res.json()["detail"]["code"] == ObisCatalogErrorCode.OBIS_BUILTIN_DELETE_FORBIDDEN.value


@pytest.mark.unit
def test_obis_endpoints_bulk_import_csv_endpoint() -> None:
    client, harness, platform_store = _build_obis_client()
    op_tok = harness.mint_token("usr_operator")
    csv_text = (
        "obis_code,display_name,plain_english_description,category,unit\n"
        "1.0.33.7.0.255,Phase L1 PF,Live phase 1 power factor,POWER_QUALITY,1\n"
    )
    res = client.post(
        "/api/v1/obis-codes/import",
        json={"csv_text": csv_text, "dry_run": False, "reason": "Import utility OBIS pack"},
        headers={"Authorization": f"Bearer {op_tok}"},
    )
    assert res.status_code == 200
    assert res.json()["created_count"] == 1
    assert platform_store.audit_entries[0].action == EnergyAuditAction.OBIS_CODE_IMPORT.value


@pytest.mark.unit
def test_obis_endpoints_fail_closed_503_when_repo_unwired() -> None:
    client, harness, _ = _build_obis_client(with_repo=False)
    viewer_tok = harness.mint_token("usr_viewer")
    res = client.get(
        "/api/v1/obis-codes",
        headers={"Authorization": f"Bearer {viewer_tok}"},
    )
    assert res.status_code == 503
    assert res.json()["detail"]["code"] == ObisCatalogErrorCode.OBIS_CATALOG_REPO_UNAVAILABLE.value

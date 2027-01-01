"""Pure unit tests for Entity Map & Entity Sync Routes FastAPI endpoints (PII + AuthZ + CRUD)."""

from __future__ import annotations

from typing import cast

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from audit import OperatorAuditEntry
from authz import (
    ActorType,
    AuthzDecision,
    AuthzEffect,
    AuthzReasonCode,
    PlatformCapability,
)
from energy.data.read_models.api_state import ENERGY_STATE_KEY, EnergyApiState
from energy.domain.models import Consumer, EnergyAuditAction, EnergyEntity
from energy.use_cases.entity_sync.routes import router as entity_sync_router
from energy.use_cases.entity_sync.sync_route_routes import router as sync_route_router
from entity_map import (
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
)
from entity_map.testing import (
    InMemoryEntitySyncRouteRepository,
    InMemoryGlobalEntityMapRepository,
)
from http_api import (
    ApiHostServices,
    ApiModuleExtensions,
    AuthenticatedOperator,
    AuthzRuntimePort,
    IngressTemporalDispatcherPort,
    PlatformOpsStorePort,
)
from seedwork import AuthorizationError, DomainError, JsonDict, Result, TransientError

from ....in_memory_consumer_repo import InMemoryConsumerRepo
from ._fakes import FIXED_NOW


class _AllowAuthzRuntime(AuthzRuntimePort):
    """Deterministic local PDP runtime granting configured capabilities."""

    def __init__(self, *, allow_pii: bool, allow_admin: bool = True) -> None:
        self._allow_pii = allow_pii
        self._allow_admin = allow_admin

    async def authorize_request(
        self,
        *,
        bearer_token: str | None,
        required_capability: PlatformCapability | str,
        resource_type: str,
        resource_id: str | None = None,
        org_unit_id: str | None = None,
        client_ip: str | None = None,
        isolation_scope: str = "default",
        required_root_org_unit_id: str | None = None,
        requested_tenant_id: str | None = None,
    ) -> Result[AuthenticatedOperator, DomainError]:
        _ = (
            bearer_token,
            resource_type,
            resource_id,
            org_unit_id,
            client_ip,
            isolation_scope,
            required_root_org_unit_id,
            requested_tenant_id,
        )
        cap_val = (
            required_capability.value
            if isinstance(required_capability, PlatformCapability)
            else required_capability
        )
        if cap_val == PlatformCapability.PII_VIEWER.value and not self._allow_pii:
            return Result.fail(
                AuthorizationError(
                    code="PII_VIEWER_DENIED",
                    message="Caller lacks PII_VIEWER capability.",
                    remediation_hint="Grant pii:viewer role to view unmasked PII.",
                )
            )
        if cap_val == PlatformCapability.OPS_REPLAY_ADMIN.value and not self._allow_admin:
            return Result.fail(
                AuthorizationError(
                    code="ADMIN_DENIED",
                    message="Caller lacks OPS_REPLAY_ADMIN capability.",
                    remediation_hint="Grant ops:replay_admin role.",
                )
            )
        decision = AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
        )
        return Result.ok(
            AuthenticatedOperator(
                subject="op_support_1",
                org_unit_id="discom_mh",
                actor_type=ActorType.HUMAN,
                decision=decision,
                email="support@discom.in",
                roles=("role_ops_operator",),
            )
        )


class _RecordingOpsStore:
    def __init__(self, *, fail_audit: bool = False) -> None:
        self.audits: list[OperatorAuditEntry] = []
        self._fail_audit = fail_audit

    async def append_audit_log(self, entry: OperatorAuditEntry) -> Result[None, DomainError]:
        if self._fail_audit:
            return Result.fail(
                TransientError(
                    code="AUDIT_WRITE_FAILED",
                    message="Simulated audit log outage.",
                    remediation_hint="Refuse unmasked PII read.",
                )
            )
        self.audits.append(entry)
        return Result.ok(None)


class _RecordingDispatcher:
    def __init__(self) -> None:
        self.started: list[tuple[str, str, JsonDict]] = []

    async def start_command_workflow(
        self,
        *,
        workflow_type: str,
        workflow_id: str,
        payload: JsonDict,
        task_queue: str | None = None,
    ) -> Result[str, DomainError]:
        _ = task_queue
        self.started.append((workflow_type, workflow_id, payload))
        return Result.ok(workflow_id)

    async def signal_command_workflow(
        self,
        *,
        workflow_id: str,
        signal_name: str,
        payload: JsonDict,
    ) -> Result[bool, DomainError]:
        _ = (workflow_id, signal_name, payload)
        return Result.ok(True)


async def _build_test_app(
    *, allow_pii: bool, fail_audit: bool = False
) -> tuple[FastAPI, InMemoryGlobalEntityMapRepository, _RecordingOpsStore, _RecordingDispatcher]:
    app = FastAPI()
    app.include_router(entity_sync_router)
    app.include_router(sync_route_router)

    consumers = InMemoryConsumerRepo()
    gem = InMemoryGlobalEntityMapRepository()
    routes = InMemoryEntitySyncRouteRepository()
    ops_store = _RecordingOpsStore(fail_audit=fail_audit)
    dispatcher = _RecordingDispatcher()

    sap_c = Consumer.create(
        account_number="CA-100234",
        full_name="Rajesh Deshmukh",
        email="rajesh.d@discom.in",
        phone="+91-9876543210",
        group_id="ig_grp_ca_100234",
        source_connection_id="ig_con_sap_isu",
        external_entity_id="SAP-BP-101",
        is_primary=True,
        updated_at_utc=FIXED_NOW,
    ).unwrap()
    oms_c = Consumer.create(
        account_number="CA-100234",
        full_name="Rajesh Deshmukh",
        email="rajesh.d@discom.in",
        phone="+91-9111111111",
        group_id="ig_grp_ca_100234",
        source_connection_id="ig_con_oms",
        external_entity_id="OMS-CUST-88",
        is_primary=False,
        updated_at_utc=FIXED_NOW,
    ).unwrap()
    await consumers.upsert(sap_c)
    await consumers.upsert(oms_c)
    await gem.upsert(
        GlobalEntityMapEntry.create(
            group_id="ig_grp_ca_100234",
            entity_type=EnergyEntity.CONSUMER.value,
            canonical_row_id=sap_c.id,
            connection_id="ig_con_sap_isu",
            external_system="sap_isu",
            external_entity="Consumer",
            external_id="SAP-BP-101",
            natural_key="CA-100234",
            is_origin=True,
            sync_status=GemSyncStatus.SYNCED,
            last_operation=GemOperation.CREATE,
            now_utc=FIXED_NOW,
        ).unwrap()
    )
    await gem.upsert(
        GlobalEntityMapEntry.create(
            group_id="ig_grp_ca_100234",
            entity_type=EnergyEntity.CONSUMER.value,
            canonical_row_id=oms_c.id,
            connection_id="ig_con_oms",
            external_system="oms",
            external_entity="Customer",
            external_id="OMS-CUST-88",
            natural_key="CA-100234",
            is_origin=False,
            sync_status=GemSyncStatus.FAILED,
            last_error_code="UPSTREAM_HTTP_503",
            last_operation=GemOperation.CREATE,
            now_utc=FIXED_NOW,
        ).unwrap()
    )

    state = EnergyApiState(
        consumer_repo=consumers,
        gem_repo=gem,
        sync_route_repo=routes,
        ingress_dispatcher=cast("IngressTemporalDispatcherPort", dispatcher),
    )
    app.state.api_host = ApiHostServices(
        authz_runtime=_AllowAuthzRuntime(allow_pii=allow_pii),
        platform_ops_store=cast("PlatformOpsStorePort", ops_store),
        module_extensions=ApiModuleExtensions(module_state={ENERGY_STATE_KEY: state}),
    )
    return app, gem, ops_store, dispatcher


@pytest.mark.unit
@pytest.mark.asyncio
async def test_group_detail_masks_pii_without_pii_viewer_capability() -> None:
    app, _, ops_store, _ = await _build_test_app(allow_pii=False)
    client = TestClient(app)
    resp = client.get(
        "/api/v1/entity-map/groups/ig_grp_ca_100234",
        headers={"Authorization": "Bearer test-token"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["group_id"] == "ig_grp_ca_100234"
    assert len(body["gem_entries"]) == 2
    assert len(body["app_records"]) == 2
    assert all(r["fields"]["full_name"] != "Rajesh Deshmukh" for r in body["app_records"])
    assert len(ops_store.audits) == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_group_detail_fails_closed_before_db_read_when_audit_fails() -> None:
    app, _, _, _ = await _build_test_app(allow_pii=True, fail_audit=True)
    client = TestClient(app)
    resp = client.get(
        "/api/v1/entity-map/groups/ig_grp_nonexistent",
        headers={"Authorization": "Bearer test-token"},
    )
    # Audit fails BEFORE group existence lookup -> 503 (never leaks 404 or PII!)
    assert resp.status_code == 503


@pytest.mark.unit
@pytest.mark.asyncio
async def test_group_detail_audits_unmasked_pii_with_pii_viewer_capability() -> None:
    app, _, ops_store, _ = await _build_test_app(allow_pii=True)
    client = TestClient(app)
    resp = client.get(
        "/api/v1/entity-map/groups/ig_grp_ca_100234",
        headers={"Authorization": "Bearer test-token"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert any(r["fields"]["full_name"] == "Rajesh Deshmukh" for r in body["app_records"])
    phone_diff = next(d for d in body["field_diffs"] if d["field_name"] == "phone")
    assert phone_diff["has_drift"] is True
    assert len(ops_store.audits) == 1
    assert ops_store.audits[0].action == EnergyAuditAction.ENTITY_MAP_PII_READ.value


@pytest.mark.unit
@pytest.mark.asyncio
async def test_failures_listing_with_sync_route_crud_endpoints() -> None:
    app, _, ops_store, dispatcher = await _build_test_app(allow_pii=False)
    client = TestClient(app)
    headers = {"Authorization": "Bearer test-token"}

    fail_resp = client.get("/api/v1/entity-map/failures", headers=headers)
    assert fail_resp.status_code == 200
    assert fail_resp.json()["total_count"] == 1
    assert fail_resp.json()["items"][0]["external_id"] == "OMS-CUST-88"

    create_resp = client.post(
        "/api/v1/entity-sync-routes",
        headers=headers,
        json={
            "name": "SAP IS-U <-> Consumer Portal",
            "entity_type": "CONSUMER",
            "source_connection_id": "ig_con_sap_isu",
            "target_connection_id": "ig_con_portal",
            "sync_direction": "TWO_WAY",
            "allowed_operations": ["CREATE", "UPDATE"],
            "synced_fields": ["phone", "email"],
            "conflict_policy": "FIELD_OWNERSHIP",
            "field_owners": {"phone": "ig_con_portal"},
            "reason": "Enable 2-way portal contact updates",
        },
    )
    assert create_resp.status_code == 201
    route_id = create_resp.json()["id"]

    patch_resp = client.patch(
        f"/api/v1/entity-sync-routes/{route_id}",
        headers=headers,
        json={"is_enabled": False, "reason": "Pause during maintenance window"},
    )
    assert patch_resp.status_code == 200
    assert patch_resp.json()["is_enabled"] is False

    push_resp = client.post(
        f"/api/v1/entity-sync-routes/{route_id}/initial-push",
        headers=headers,
        json={"target_app_slug": "consumer_portal", "reason": "Seed newly onboarded portal"},
    )
    assert push_resp.status_code == 202
    assert len(dispatcher.started) == 1

    del_resp = client.delete(f"/api/v1/entity-sync-routes/{route_id}", headers=headers)
    assert del_resp.status_code == 200
    assert del_resp.json()["deleted"] is True
    assert len(ops_store.audits) == 4

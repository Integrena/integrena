"""Unit tests for fail-closed PII audit-before-read on GET /api/v1/lineage/search."""

from __future__ import annotations

from typing import cast

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from audit import OperatorAuditEntry, PlatformAuditAction
from authz import (
    ActorType,
    AuthzDecision,
    AuthzEffect,
    AuthzReasonCode,
    PlatformCapability,
)
from http_api import ApiHostServices, AuthenticatedOperator, PlatformOpsStorePort
from http_api.routers import lineage as lineage_router_module
from runtime.entity_specs import PiiVisibilityMode
from seedwork import AuthorizationError, DomainError, JsonDict, Result, TransientError


class _StubAuthzRuntime:
    def __init__(self, *, allow_pii: bool) -> None:
        self._allow_pii = allow_pii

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
        if required_capability == PlatformCapability.PII_VIEWER and not self._allow_pii:
            return Result.fail(
                AuthorizationError(
                    code="PII_VIEWER_DENIED",
                    message="Operator lacks PII viewer entitlement.",
                )
            )
        return Result.ok(
            AuthenticatedOperator(
                subject="usr_support",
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
        )


class _SpyOpsStore:
    def __init__(self, *, fail_audit: bool = False) -> None:
        self._fail_audit = fail_audit
        self.events: list[str] = []
        self.audit_entries: list[OperatorAuditEntry] = []

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        self.events.append("audit_append")
        if self._fail_audit:
            return Result.fail(
                TransientError(code="AUDIT_DB_DOWN", message="Audit table unreachable.")
            )
        self.audit_entries.append(entry)
        return Result.ok(entry)


class _SpyLineageService:
    def __init__(self, events: list[str]) -> None:
        self._events = events
        self.calls: list[tuple[str, PiiVisibilityMode]] = []

    async def search_lineage(
        self,
        *,
        query: str,
        visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED,
    ) -> Result[JsonDict, DomainError]:
        self._events.append("search_lineage")
        self.calls.append((query, visibility_mode))
        return Result.ok(
            {"query": query, "pii_masked": visibility_mode is not PiiVisibilityMode.UNMASKED}
        )


def _make_app(
    *,
    allow_pii: bool,
    ops_store: _SpyOpsStore | None,
    service: _SpyLineageService,
) -> TestClient:
    app = FastAPI()
    app.state.api_host = ApiHostServices(
        authz_runtime=_StubAuthzRuntime(allow_pii=allow_pii),
        platform_ops_store=cast(PlatformOpsStorePort, ops_store) if ops_store is not None else None,
        lineage_search_service=service,
    )
    app.include_router(lineage_router_module.router)
    return TestClient(app)


@pytest.mark.unit
def test_lineage_search_fails_closed_before_read_when_audit_store_missing() -> None:
    events: list[str] = []
    svc = _SpyLineageService(events)
    client = _make_app(allow_pii=True, ops_store=None, service=svc)

    resp = client.get("/api/v1/lineage/search?q=alice", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 503
    assert resp.json()["detail"]["code"] == "AUDIT_STORE_UNAVAILABLE"
    assert svc.calls == []


@pytest.mark.unit
def test_lineage_search_audits_unmasked_access_strictly_before_db_read() -> None:
    store = _SpyOpsStore()
    svc = _SpyLineageService(store.events)
    client = _make_app(allow_pii=True, ops_store=store, service=svc)

    resp = client.get("/api/v1/lineage/search?q=M-100", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 200
    assert store.events == ["audit_append", "search_lineage"]
    assert len(store.audit_entries) == 1
    assert store.audit_entries[0].action == PlatformAuditAction.PII_RECORD_VIEW.value
    assert store.audit_entries[0].resource_type == "lineage"
    assert store.audit_entries[0].resource_id == "M-100"


@pytest.mark.unit
def test_lineage_search_masked_viewer_skips_pii_audit_write() -> None:
    store = _SpyOpsStore()
    svc = _SpyLineageService(store.events)
    client = _make_app(allow_pii=False, ops_store=store, service=svc)

    resp = client.get("/api/v1/lineage/search?q=M-100", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 200
    assert store.events == ["search_lineage"]
    assert store.audit_entries == []
    assert svc.calls == [("M-100", PiiVisibilityMode.MASKED)]

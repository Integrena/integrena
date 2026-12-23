"""Focused SRP tests for Data Explorer PII masking, audit logging, and fail-closed PDP guards."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import httpx
import pytest

from audit import PlatformAuditAction
from authz import (
    ActorType,
    AuthzDecision,
    AuthzEffect,
    AuthzReasonCode,
    PlatformCapability,
)
from energy.domain.entity_specs import ENERGY_ENTITY_TABLE_SPECS
from energy.domain.models import Premise
from http_api import (
    AuthenticatedOperator,
    EntityRecordsFilterDto,
    GenericEntityStorePort,
    OrphanCheckItemDto,
    PiiVisibilityMode,
    PlatformEntityCatalogService,
)
from runtime.entity_specs import EntityTableSpec, OrphanCheckRule
from seedwork import DomainError, OpsPage, Result, TransientError

from ._energy_fakes import (
    InMemoryEnergyOpsStore,
    build_energy_test_app,
    build_explorer_app,
)
from ._energy_fakes._entity_store_fake import InMemoryEnergyGenericEntityStore


@pytest.mark.unit
async def test_data_explorer_masks_pii_without_audit_entry() -> None:
    harness, _energy_store, platform_store, client = build_explorer_app()
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        masked_list = await client.get(
            "/api/v1/data/entities/consumers/records", headers=viewer_headers
        )
        assert masked_list.status_code == 200
        masked_body = masked_list.json()
        assert masked_body["pii_masked"] is True
        assert masked_body["rows"][0]["full_name"] == "E*** R***"
        assert masked_body["rows"][0]["email"] == "el***@utility.test"
        assert masked_body["rows"][0]["phone"] == "***-***-0199"

        masked_detail = await client.get(
            "/api/v1/data/entities/consumers/records/ACCT-100",
            headers=viewer_headers,
        )
        assert masked_detail.status_code == 200
        assert masked_detail.json()["pii_masked"] is True
        assert masked_detail.json()["data"]["full_name"] == "E*** R***"
        assert len(platform_store.audit_entries) == 0


@pytest.mark.unit
async def test_data_explorer_audits_unmasked_pii_list_access() -> None:
    harness, _energy_store, platform_store, client = build_explorer_app()
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}
    async with client:
        unmasked_list = await client.get(
            "/api/v1/data/entities/consumers/records",
            headers=admin_headers,
        )
        assert unmasked_list.status_code == 200
        body = unmasked_list.json()
        assert body["pii_masked"] is False
        assert body["rows"][0]["full_name"] == "Elena Rostova"
        assert body["rows"][0]["email"] == "elena.rostova@utility.test"
        assert len(platform_store.audit_entries) == 1
        assert platform_store.audit_entries[0].action == PlatformAuditAction.PII_RECORD_VIEW.value
        assert platform_store.audit_entries[0].resource_type == "data:consumers"
        assert platform_store.audit_entries[0].resource_id == "*list"
        assert platform_store.audit_entries[0].metadata["access_mode"] == "list"


@pytest.mark.unit
async def test_data_explorer_audits_unmasked_pii_detail_access() -> None:
    harness, _energy_store, platform_store, client = build_explorer_app()
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}
    async with client:
        unmasked_detail = await client.get(
            "/api/v1/data/entities/consumers/records/ACCT-100",
            headers=admin_headers,
        )
        assert unmasked_detail.status_code == 200
        assert unmasked_detail.json()["pii_masked"] is False
        assert unmasked_detail.json()["data"]["full_name"] == "Elena Rostova"
        assert unmasked_detail.json()["data"]["email"] == "elena.rostova@utility.test"
        assert len(platform_store.audit_entries) == 1
        assert platform_store.audit_entries[0].action == PlatformAuditAction.PII_RECORD_VIEW.value
        assert platform_store.audit_entries[0].resource_type == "data:consumers"
        assert platform_store.audit_entries[0].metadata["access_mode"] == "detail"


@pytest.mark.unit
async def test_data_explorer_fails_closed_when_pdp_unavailable_on_pii() -> None:
    harness, energy_store, platform_store, _client = build_explorer_app()
    base_authz = harness.authz_runtime

    class _PiiUnavailableAuthzRuntime:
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
            if required_capability == PlatformCapability.PII_VIEWER:
                return Result.fail(
                    TransientError(
                        code="AUTHZ_UNAVAILABLE",
                        message="Simulated Local PDP outage for PII check.",
                        remediation_hint="Retry after PDP recovers.",
                    )
                )
            return await base_authz.authorize_request(
                bearer_token=bearer_token,
                required_capability=required_capability,
                resource_type=resource_type,
                resource_id=resource_id,
                org_unit_id=org_unit_id,
                client_ip=client_ip,
                isolation_scope=isolation_scope,
                required_root_org_unit_id=required_root_org_unit_id,
                requested_tenant_id=requested_tenant_id,
            )

    app = build_energy_test_app(
        authz_runtime=_PiiUnavailableAuthzRuntime(),
        energy_ops_store=energy_store,
        platform_ops_store=platform_store,
    )
    client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
    headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    async with client:
        resp = await client.get("/api/v1/data/entities/consumers/records", headers=headers)
        assert resp.status_code == 503
        assert resp.json()["detail"]["code"] == "AUTHZ_UNAVAILABLE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_get_data_entity_detail_requires_operator_for_unmasked_pii() -> None:
    premise = Premise.create(premise_code="PRM-PII", street_address="500 Secret Ave").unwrap()
    service = PlatformEntityCatalogService(
        specs=ENERGY_ENTITY_TABLE_SPECS,
        entity_store=InMemoryEnergyGenericEntityStore(InMemoryEnergyOpsStore(premises=(premise,))),
    )

    res = await service.get_entity_record_detail(
        entity_key="premises",
        record_id=premise.id,
        visibility_mode=PiiVisibilityMode.UNMASKED,
        operator=None,
    )

    assert res.is_err
    assert res.unwrap_err().code == "PII_AUDIT_OPERATOR_REQUIRED"


class _TrackingGenericEntityStore(GenericEntityStorePort):
    """Spy verifying pre-DB fail-closed audit guards never touch storage."""

    def __init__(self) -> None:
        self.list_calls = 0
        self.detail_calls = 0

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
        self,
        spec: EntityTableSpec,
        *,
        record_id: str,
    ) -> Mapping[str, object] | None:
        _ = (spec, record_id)
        self.detail_calls += 1
        return None

    async def run_orphan_checks(
        self,
        rules: Sequence[OrphanCheckRule],
    ) -> tuple[OrphanCheckItemDto, ...]:
        _ = rules
        return ()


def _pii_operator() -> AuthenticatedOperator:
    return AuthenticatedOperator(
        subject="usr_pii",
        org_unit_id="org_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=("pii_viewer",),
        ),
        client_ip="127.0.0.1",
        roles=("pii_viewer",),
    )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_list_data_entity_records_fails_closed_before_db_when_audit_store_unwired() -> None:
    store = _TrackingGenericEntityStore()
    service = PlatformEntityCatalogService(
        specs=ENERGY_ENTITY_TABLE_SPECS,
        entity_store=store,
        audit_store=None,
    )

    res = await service.list_entity_records(
        EntityRecordsFilterDto(
            entity_key="consumers",
            visibility_mode=PiiVisibilityMode.UNMASKED,
        ),
        operator=_pii_operator(),
    )

    assert res.is_err
    assert res.unwrap_err().code == "AUDIT_STORE_UNAVAILABLE"
    assert store.list_calls == 0


@pytest.mark.unit
@pytest.mark.asyncio
async def test_get_data_entity_detail_fails_closed_before_db_when_audit_store_unwired() -> None:
    store = _TrackingGenericEntityStore()
    service = PlatformEntityCatalogService(
        specs=ENERGY_ENTITY_TABLE_SPECS,
        entity_store=store,
        audit_store=None,
    )

    res = await service.get_entity_record_detail(
        entity_key="premises",
        record_id="ig_prm_1",
        visibility_mode=PiiVisibilityMode.UNMASKED,
        operator=_pii_operator(),
    )

    assert res.is_err
    assert res.unwrap_err().code == "AUDIT_STORE_UNAVAILABLE"
    assert store.detail_calls == 0

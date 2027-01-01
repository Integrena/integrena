"""Platform-only mode fail-closed isolation tests (empty plugin bundle, masking, allowlists)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from api import ApiRuntime, create_app
from api.adapters.pipeline_catalog import DeclarativePipelineCatalogAdapter
from api.application import (
    CreateWebhookEventRouteCommand,
    CreateWebhookEventRouteUseCase,
    SaveConnectionEntitiesCommand,
    SaveConnectionEntitiesUseCase,
    UpsertConnectionEntityInput,
)
from api.ports import AuthenticatedOperator
from authz import ActorType, AuthzDecision, AuthzEffect, AuthzReasonCode
from config import RuntimeSettings
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    PipelineGraphSpec,
    PlatformConnectionCategory,
)
from delivery_ledger import DeliveryLedgerEntry, DeliveryTransport
from http_api import PipelineStageStatusDto
from runtime.api import compose_api_module_catalog
from runtime.entity_specs import PiiVisibilityMode
from seedwork import DomainError, JsonDict, Result
from temporal import WorkflowExecutionPage, WorkflowExecutionStatus
from webhooks import (
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
)

from ._connection_test_fakes import InMemoryConnectionRepo, InMemoryWebhookEndpointRepo
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness
from ._workflow_test_fakes import StubWorkflowOps


def _make_operator(subject: str, roles: tuple[str, ...]) -> AuthenticatedOperator:
    return AuthenticatedOperator(
        subject=subject,
        org_unit_id="opco_root",
        actor_type=ActorType.HUMAN,
        decision=AuthzDecision(
            effect=AuthzEffect.ALLOW,
            reason_code=AuthzReasonCode.ALLOWED_BY_RBAC,
            effective_role_ids=roles,
        ),
        client_ip="127.0.0.1",
        roles=roles,
    )


@pytest.mark.unit
def test_create_app_platform_only_mode_exposes_common_connectors_without_module_routes() -> None:
    harness = OidcTestHarness()
    app = create_app(
        settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
        ),
        manifests=(),
    )
    resp = TestClient(app).get(
        "/api/v1/connections/catalog",
        headers={"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"},
    )
    assert resp.status_code == 200
    vendors = {item["vendor"] for item in resp.json()["items"]}
    assert {"generic_rest", "kafka", "sftp", "webhook", "sap_isu", "itron"}.issubset(vendors)
    assert len(vendors) == 16
    assert app.state.api_host.resolved_module_catalog().module_names == ()


@pytest.mark.unit
def test_create_app_rejects_duplicate_module_configuration() -> None:
    with pytest.raises(ValueError, match="Cannot pass both 'manifests' and a 'runtime'"):
        create_app(
            settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
            runtime=ApiRuntime(
                authz_runtime=None,
                module_catalog=compose_api_module_catalog(()),
            ),
            manifests=(),
        )


@pytest.mark.unit
def test_platform_only_mode_rejects_unregistered_connection_category() -> None:
    harness = OidcTestHarness()
    app = create_app(
        settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
            connection_repo=InMemoryConnectionRepo(),
            allow_http_endpoints=True,
        ),
        manifests=(),
    )
    resp = TestClient(app).post(
        "/api/v1/connections",
        headers={"Authorization": f"Bearer {harness.mint_token('usr_operator')}"},
        json={
            "slug": "unknown-cat-blocked",
            "name": "Blocked Custom",
            "category": "UNREGISTERED_VERTICAL",
            "vendor": "custom_vendor",
            "protocol": "REST",
            "endpoint_url": "https://hes.example.com/api",
            "auth_type": "NONE",
        },
    )
    assert resp.status_code == 422
    assert resp.json()["detail"]["code"] == "UNSUPPORTED_CONNECTION_CATEGORY"


@pytest.mark.unit
def test_platform_only_mode_masks_delivery_payload_without_pii_viewer() -> None:
    harness = OidcTestHarness()
    ops_store = InMemoryPlatformOpsStore()
    entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-plat-only-pii",
        target_system="oms",
        transport=DeliveryTransport.REST,
        entity_type="METER_EVENT",
        entity_id="mev-1",
        correlation_id="corr-1",
        payload_sha256="a" * 64,
        request_payload_json={"secret_customer": "Jane Doe"},
        record_count=1,
        created_at_utc=datetime(2026, 6, 1, tzinfo=UTC),
    ).unwrap()
    ops_store.deliveries[entry.id] = entry
    app = create_app(
        settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(authz_runtime=harness.authz_runtime, platform_ops_store=ops_store),
        manifests=(),
    )
    resp = TestClient(app).get(
        f"/api/v1/deliveries/{entry.id}",
        headers={"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"},
    )
    assert resp.status_code == 200
    assert resp.json()["request_payload_json"] is None


@pytest.mark.unit
def test_platform_only_mode_list_workflows_unmatched_tag_returns_200_empty() -> None:
    class _StrictWorkflowOps(StubWorkflowOps):
        def __init__(self) -> None:
            super().__init__()
            self.calls = 0

        async def list_workflows(
            self,
            *,
            status: WorkflowExecutionStatus | None = None,
            workflow_type: str | None = None,
            workflow_types: Sequence[str] | None = None,
            task_queue: str | None = None,
            workflow_id_prefix: str | None = None,
            page_size: int = 25,
            next_page_token: str | None = None,
        ) -> Result[WorkflowExecutionPage, DomainError]:
            _ = (
                status,
                workflow_type,
                workflow_types,
                task_queue,
                workflow_id_prefix,
                page_size,
                next_page_token,
            )
            self.calls += 1
            raise AssertionError("list_workflows must not be called for an unmatched tag filter")

    harness = OidcTestHarness()
    wf_ops = _StrictWorkflowOps()
    app = create_app(
        settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            workflow_ops=wf_ops,
        ),
        manifests=(),
    )
    resp = TestClient(app).get(
        "/api/v1/workflows?tag=outage",
        headers={"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"},
    )
    assert resp.status_code == 200
    assert resp.json() == {"items": [], "next_page_token": None}
    assert wf_ops.calls == 0


@pytest.mark.unit
async def test_save_connection_entities_platform_only_rejects_unregistered_entity_type() -> None:
    now = datetime(2026, 6, 1, tzinfo=UTC)
    conn = ConnectionSpec.create(
        slug="generic-api",
        name="Generic API",
        category=PlatformConnectionCategory.GENERIC,
        vendor="generic",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://api.example.com",
        auth_type=ConnectionAuthType.NONE,
        now_utc=now,
    ).unwrap()

    repo = InMemoryConnectionRepo()
    repo.connections[conn.id] = conn
    res = await SaveConnectionEntitiesUseCase(connection_repo=repo, clock=lambda: now).execute(
        SaveConnectionEntitiesCommand(
            connection_id=conn.id,
            entities=(
                UpsertConnectionEntityInput(
                    source_entity_name="meters",
                    canonical_entity_type="METER_ASSET",
                ),
            ),
        ),
        operator=_make_operator("usr_operator", ("operator",)),
    )
    assert res.is_err
    assert res.unwrap_err().code == "UNSUPPORTED_ENTITY"


@pytest.mark.unit
async def test_create_webhook_event_route_platform_only_rejects_unallowlisted_workflow() -> None:
    now = datetime(2026, 6, 1, tzinfo=UTC)
    endpoint = WebhookEndpoint.create(
        endpoint_slug="inbound-events",
        name="Inbound Events",
        verification_strategy=VerificationStrategy.HMAC_SHA256,
        primary_secret_ref="env://WEBHOOK_SECRET",
        now_utc=now,
    ).unwrap()

    repo = InMemoryWebhookEndpointRepo()
    repo.endpoints[endpoint.id] = endpoint
    res = await CreateWebhookEventRouteUseCase(
        webhook_endpoint_repo=repo,
        clock=lambda: now,
    ).execute(
        CreateWebhookEventRouteCommand(
            endpoint_id=endpoint.id,
            event_pattern="disconnect.requested",
            payload_semantic=PayloadSemantic.COMMAND,
            dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
            target_ref="energy.RemoteDisconnectBatchWorkflow",
        ),
        operator=_make_operator("usr_admin", ("admin",)),
    )
    assert res.is_err
    assert res.unwrap_err().code == "WORKFLOW_NOT_WEBHOOK_TRIGGERABLE"


@pytest.mark.unit
def test_workflow_detail_platform_only_masks_pipeline_payload() -> None:
    harness = OidcTestHarness()
    ops_store = InMemoryPlatformOpsStore()
    entry = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-wf-detail-mask",
        target_system="oms",
        transport=DeliveryTransport.REST,
        entity_type="METER_EVENT",
        entity_id="wf-outage-1",
        correlation_id="wf-outage-1",
        payload_sha256="b" * 64,
        request_payload_json={"customer_name": "Sensitive Customer"},
        record_count=1,
        created_at_utc=datetime(2026, 6, 1, tzinfo=UTC),
    ).unwrap()
    ops_store.deliveries[entry.id] = entry
    app = create_app(
        settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            platform_ops_store=ops_store,
            workflow_ops=StubWorkflowOps(detail_workflow_type="sample.EscalationWorkflow"),
        ),
        manifests=(),
    )
    resp = TestClient(app).get(
        "/api/v1/workflows/wf-outage-1",
        headers={"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"},
    )
    assert resp.status_code == 200
    assert len(resp.json()["deliveries"]) == 1
    assert resp.json()["deliveries"][0]["request_payload_json"] is None


@pytest.mark.unit
def test_platform_only_mode_serves_observability_routes_with_zero_solutions() -> None:
    """Platform-only mode (manifests=()) serves Root-1 health, pipelines, and lineage (200)."""

    class _StubHealthService:
        async def get_health_overview(
            self, *, instance_id: str, env: str
        ) -> Result[JsonDict, DomainError]:
            return Result.ok(
                {
                    "instance_id": instance_id,
                    "env": env,
                    "computed_at_utc": "2027-01-01T00:00:00+00:00",
                    "inbound_events_24h": 0,
                    "quarantined_events_24h": 0,
                    "deliveries_succeeded_24h": 0,
                    "deliveries_failed_24h": 0,
                    "delivery_success_rate_pct": None,
                    "active_workflows": 0,
                    "failed_workflows_24h": 0,
                    "active_connections": 0,
                    "unhealthy_connections": 0,
                    "waiting_correlations": 0,
                    "expired_correlations_24h": 0,
                    "extra_kpis": [],
                }
            )

    class _StubPipelineMetrics:
        async def compute_stage_metrics(
            self, specs: Sequence[PipelineGraphSpec], *, since_utc: datetime
        ) -> Mapping[str, tuple[PipelineStageStatusDto, ...]]:
            _ = (specs, since_utc)
            return {}

    class _StubLineageService:
        async def search_lineage(
            self,
            *,
            query: str,
            visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED,
        ) -> Result[JsonDict, DomainError]:
            return Result.ok(
                {
                    "query": query,
                    "pii_masked": visibility_mode is not PiiVisibilityMode.UNMASKED,
                    "matched_records": [],
                    "related_records": [],
                    "raw_events": [],
                    "traces": [],
                    "deliveries": [],
                    "gem_entries": [],
                    "workflow_links": [],
                    "diagnosis": {
                        "severity": "INFO",
                        "has_failures": False,
                        "headline": "No matches.",
                        "remediation_hint": "Check identifier.",
                    },
                }
            )

    harness = OidcTestHarness()
    app = create_app(
        settings=RuntimeSettings.from_env({"INTEGRENA_ENV": "local"}),
        runtime=ApiRuntime(
            authz_runtime=harness.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
            health_overview_service=_StubHealthService(),
            pipeline_catalog=DeclarativePipelineCatalogAdapter(
                specs=(), metrics_service=_StubPipelineMetrics()
            ),
            lineage_search_service=_StubLineageService(),
        ),
        manifests=(),
    )
    client = TestClient(app)
    hdrs = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}

    health_resp = client.get("/api/v1/health/overview", headers=hdrs)
    assert health_resp.status_code == 200
    assert health_resp.json()["extra_kpis"] == []

    pipe_resp = client.get("/api/v1/pipelines", headers=hdrs)
    assert pipe_resp.status_code == 200
    assert pipe_resp.json()["items"] == []

    lin_resp = client.get("/api/v1/lineage/search?q=ig_trc_1", headers=hdrs)
    assert lin_resp.status_code == 200
    assert lin_resp.json()["pii_masked"] is True
    assert lin_resp.json()["matched_records"] == []

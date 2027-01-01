"""Unified transactional/master entity-sync catalog triggers and Runs tab tests."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import cast

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from authz import PlatformCapability
from config import RuntimeSettings
from connections import (
    ConnectionAuthType,
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    SyncMode,
    schedule_id_for,
    sync_workflow_id_prefix_for,
)
from temporal import (
    WorkflowExecutionStatus,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
)

from ._workflow_index_fakes import InMemoryWorkflowIndex, OfflineTemporalOps
from ._workflow_test_fakes import StubAuthzRuntime, StubOpsStore

_NOW = datetime(2027, 1, 1, 9, 0, tzinfo=UTC)


class _MultiEntityConnectionRepo:
    def __init__(
        self,
        connections: list[ConnectionSpec],
        entities: list[ConnectionEntityConfig],
    ) -> None:
        self._connections = connections
        self._entities = entities

    async def list_connections(self) -> list[ConnectionSpec]:
        return list(self._connections)

    async def list_all_entities(self) -> list[ConnectionEntityConfig]:
        return list(self._entities)


def _build_fixture() -> tuple[TestClient, dict[str, str]]:
    sap = ConnectionSpec.create(
        slug="sap-isu",
        name="SAP IS-U",
        category="ERP",
        vendor="sap_isu",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100/sap",
        auth_type=ConnectionAuthType.NONE,
        now_utc=_NOW,
    ).unwrap()
    consumer_ent = ConnectionEntityConfig.create(
        connection_id=sap.id,
        source_entity_name="Consumer",
        canonical_entity_type="consumer",
        sync_mode=SyncMode.SCHEDULED,
        schedule_interval="15m",
        now_utc=_NOW,
    ).unwrap()
    meter_ent = ConnectionEntityConfig.create(
        connection_id=sap.id,
        source_entity_name="MeterAsset",
        canonical_entity_type="meter_asset",
        sync_mode=SyncMode.MANUAL,
        now_utc=_NOW,
    ).unwrap()

    consumer_prefix = sync_workflow_id_prefix_for(sap.id, consumer_ent.id)
    meter_prefix = sync_workflow_id_prefix_for(sap.id, meter_ent.id)
    consumer_sched_id = schedule_id_for(sap.id, consumer_ent.id)

    wf_initial_sync = f"{consumer_prefix}-initial-20270101"
    wf_initial_push = "entity-sync:initial-push:consumer:ig_esr_01:ig_trc_01"
    wf_meter_sync = f"{meter_prefix}-initial-20270101"
    wf_meter_push = "entity-sync:initial-push:meter_asset:ig_esr_02:ig_trc_02"

    index = InMemoryWorkflowIndex()
    index.executions[wf_initial_sync] = WorkflowExecutionSummary(
        workflow_id=wf_initial_sync,
        run_id="run-consumer-initial-sync",
        workflow_type="platform.ConnectionEntitySyncWorkflow",
        status=WorkflowExecutionStatus.COMPLETED,
        task_queue="default",
        start_time_utc=_NOW - timedelta(minutes=10),
        close_time_utc=_NOW - timedelta(minutes=9),
        execution_duration_ms=4200,
        history_length=12,
    )
    index.executions[wf_initial_push] = WorkflowExecutionSummary(
        workflow_id=wf_initial_push,
        run_id="run-consumer-initial-push",
        workflow_type="platform.EntityInitialPushWorkflow",
        status=WorkflowExecutionStatus.COMPLETED,
        task_queue="default",
        start_time_utc=_NOW - timedelta(minutes=2),
        close_time_utc=_NOW - timedelta(minutes=1),
        execution_duration_ms=2100,
        history_length=8,
    )
    index.executions[wf_meter_sync] = WorkflowExecutionSummary(
        workflow_id=wf_meter_sync,
        run_id="run-meter-initial-sync",
        workflow_type="platform.ConnectionEntitySyncWorkflow",
        status=WorkflowExecutionStatus.COMPLETED,
        task_queue="default",
        start_time_utc=_NOW - timedelta(minutes=5),
        close_time_utc=_NOW - timedelta(minutes=4),
        execution_duration_ms=1500,
        history_length=9,
    )
    index.executions[wf_meter_push] = WorkflowExecutionSummary(
        workflow_id=wf_meter_push,
        run_id="run-meter-initial-push",
        workflow_type="platform.EntityInitialPushWorkflow",
        status=WorkflowExecutionStatus.COMPLETED,
        task_queue="default",
        start_time_utc=_NOW - timedelta(minutes=3),
        close_time_utc=_NOW - timedelta(minutes=2),
        execution_duration_ms=1200,
        history_length=7,
    )
    index.schedules[consumer_sched_id] = WorkflowScheduleSummary(
        schedule_id=consumer_sched_id,
        workflow_type="platform.ConnectionEntitySyncWorkflow",
        paused=False,
        notes=None,
        cadence_label="Every 15m",
        next_action_utc=_NOW + timedelta(minutes=15),
        recent_action_count=4,
    )

    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": "energy"}
        ),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime({PlatformCapability.OPS_VIEWER}),
            platform_ops_store=StubOpsStore(),
            workflow_ops=OfflineTemporalOps(),
            workflow_index=index,
            connection_repo=cast(
                ConnectionRepositoryPort,
                _MultiEntityConnectionRepo([sap], [consumer_ent, meter_ent]),
            ),
        ),
    )
    return TestClient(app), {
        "consumer_initial_sync": wf_initial_sync,
        "consumer_initial_push": wf_initial_push,
        "meter_initial_sync": wf_meter_sync,
        "meter_initial_push": wf_meter_push,
    }


@pytest.mark.unit
def test_entity_sync_workflows_expose_uniform_multi_triggers_in_catalog() -> None:
    client, ids = _build_fixture()
    resp = client.get("/api/v1/workflows/catalog", headers={"Authorization": "Bearer tok"})
    assert resp.status_code == 200
    by_type = {item["workflow_type"]: item for item in resp.json()["items"]}

    for wf_type in (
        "energy.ConsumerSyncWorkflow",
        "energy.PremiseSyncWorkflow",
        "energy.ServicePointSyncWorkflow",
        "energy.MeterAssetSyncWorkflow",
        "energy.GridTopologySyncWorkflow",
        "energy.ServiceOrderSyncWorkflow",
        "energy.WorkOrderSyncWorkflow",
    ):
        assert by_type[wf_type]["trigger_kinds"] == ["WEBHOOK", "SCHEDULED", "MANUAL"]

    consumer_item = by_type["energy.ConsumerSyncWorkflow"]
    assert consumer_item["latest_run_id"] == ids["consumer_initial_push"]
    assert consumer_item["latest_run_status"] == "COMPLETED"
    assert consumer_item["active_schedule_count"] == 1

    meter_item = by_type["energy.MeterAssetSyncWorkflow"]
    assert meter_item["latest_run_id"] == ids["meter_initial_push"]
    assert meter_item["latest_run_status"] == "COMPLETED"
    assert all("trigger_kind" not in item for item in resp.json()["items"])
    assert not any(item.get("connection_entity_id") is not None for item in resp.json()["items"])


@pytest.mark.unit
def test_consumer_sync_runs_tab_returns_unified_consumer_batch_runs() -> None:
    client, ids = _build_fixture()
    resp = client.get(
        "/api/v1/workflows",
        params={"workflow_type": "energy.ConsumerSyncWorkflow"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 200
    returned_ids = [row["workflow_id"] for row in resp.json()["items"]]
    assert returned_ids == [ids["consumer_initial_push"], ids["consumer_initial_sync"]]
    assert ids["meter_initial_sync"] not in returned_ids
    assert ids["meter_initial_push"] not in returned_ids


@pytest.mark.unit
def test_meter_asset_sync_runs_tab_scopes_to_meter_entity_sync_runs() -> None:
    client, ids = _build_fixture()
    resp = client.get(
        "/api/v1/workflows",
        params={"workflow_type": "energy.MeterAssetSyncWorkflow"},
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 200
    returned_ids = [row["workflow_id"] for row in resp.json()["items"]]
    assert returned_ids == [ids["meter_initial_push"], ids["meter_initial_sync"]]
    assert ids["consumer_initial_push"] not in returned_ids

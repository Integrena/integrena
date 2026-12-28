"""Temporal time-skipping & Replayer tests for ConnectionEntitySyncWorkflow continuation and routing."""

from __future__ import annotations

import pytest
from temporalio import activity
from temporalio.common import WorkflowIDConflictPolicy
from temporalio.testing import WorkflowEnvironment

from energy.manifest import ENERGY_PASSTHROUGH_MODULES
from energy.use_cases.master_data_sync.contracts.connection_entity_sync import (
    ConnectionEntitySyncInput,
    ConnectionEntitySyncOutcomeDto,
)
from energy.use_cases.master_data_sync.workflows.connection_entity_sync import (
    ConnectionEntitySyncWorkflow,
)
from temporal import (
    ActivityQueueTarget,
    WorkflowCatalog,
    WorkflowTaskQueue,
    activity_tier,
    build_default_worker,
    build_egress_worker,
    replay_workflow_history_json,
)


class _ChunkedSyncActivityStub:
    """Typed fake sync activity returning resumable chunks across continue_as_new generations."""

    def __init__(self, total_chunks: int) -> None:
        self._total_chunks = total_chunks
        self.received_inputs: list[ConnectionEntitySyncInput] = []
        self.task_queues_seen: list[str] = []

    @activity_tier((ActivityQueueTarget.DEFAULT, ActivityQueueTarget.EGRESS))
    @activity.defn(name="energy.execute_connection_entity_sync")
    async def execute_connection_entity_sync(
        self, cmd: ConnectionEntitySyncInput
    ) -> ConnectionEntitySyncOutcomeDto:
        self.received_inputs.append(cmd)
        self.task_queues_seen.append(activity.info().task_queue)
        chunk_num = cmd.chunks_executed + 1
        has_more = chunk_num < self._total_chunks
        return ConnectionEntitySyncOutcomeDto(
            sync_run_id=cmd.sync_run_id or "ig_run_sync_test",
            connection_id=cmd.connection_id,
            connection_entity_id=cmd.connection_entity_id,
            status="RUNNING" if has_more else "COMPLETED",
            records_fetched=cmd.prior_records_fetched + 1,
            records_synced=cmd.prior_records_synced + 1,
            records_failed=cmd.prior_records_failed,
            next_cursor=f"cur-{chunk_num}" if has_more else None,
            trace_id=cmd.trace_id or "ig_trc_sync_test",
            has_more=has_more,
        )


@pytest.mark.narrow_integration
async def test_connection_entity_sync_workflow_continues_as_new_across_generations() -> None:
    stub = _ChunkedSyncActivityStub(total_chunks=5)
    catalog = WorkflowCatalog.from_workflows((ConnectionEntitySyncWorkflow,))
    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = build_default_worker(
            client=env.client,
            activity_handlers=(stub,),
            workflow_catalog=catalog,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with worker:
            outcome = await env.client.execute_workflow(
                ConnectionEntitySyncWorkflow.run,
                ConnectionEntitySyncInput(
                    connection_id="ig_conn_1",
                    connection_entity_id="ig_ent_1",
                    trigger_type="MANUAL",
                    correlation_id="corr-can-1",
                    max_chunks_per_generation=2,
                ),
                id="sync:continue-as-new:1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )

            assert outcome.has_more is False
            assert outcome.records_synced == 5
            assert outcome.sync_run_id == "ig_run_sync_test"
            assert [inp.chunks_executed for inp in stub.received_inputs] == [0, 1, 2, 3, 4]
            assert [inp.cursor for inp in stub.received_inputs] == [
                None,
                "cur-1",
                "cur-2",
                "cur-3",
                "cur-4",
            ]
            assert stub.received_inputs[0].is_continuation is False
            assert all(inp.is_continuation for inp in stub.received_inputs[1:])

            handle = env.client.get_workflow_handle("sync:continue-as-new:1")
            history = await handle.fetch_history()
            replay_res = await replay_workflow_history_json(
                workflows=(ConnectionEntitySyncWorkflow,),
                workflow_id="sync:continue-as-new:1",
                history_json=history.to_json(),
                passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
            )
            assert replay_res.is_ok


@pytest.mark.narrow_integration
async def test_connection_entity_sync_workflow_routes_activity_to_egress_queue() -> None:
    stub = _ChunkedSyncActivityStub(total_chunks=1)
    catalog = WorkflowCatalog.from_workflows((ConnectionEntitySyncWorkflow,))
    async with await WorkflowEnvironment.start_time_skipping() as env:
        default_worker = build_default_worker(
            client=env.client,
            activity_handlers=(stub,),
            workflow_catalog=catalog,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        egress_worker = build_egress_worker(
            client=env.client,
            connection_slug="sap-cis",
            activity_handlers=(stub,),
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with default_worker, egress_worker:
            outcome = await env.client.execute_workflow(
                ConnectionEntitySyncWorkflow.run,
                ConnectionEntitySyncInput(
                    connection_id="ig_conn_sap",
                    connection_entity_id="ig_ent_sap",
                    trigger_type="SCHEDULED",
                    correlation_id="corr-egress-1",
                    egress_task_queue="egress.sap-cis",
                ),
                id="sync:egress-routing:1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
            )
            assert outcome.records_synced == 1
            assert stub.task_queues_seen == ["egress.sap-cis"]


@pytest.mark.narrow_integration
async def test_connection_entity_sync_duplicate_workflow_id_deduplicates() -> None:
    stub = _ChunkedSyncActivityStub(total_chunks=1)
    catalog = WorkflowCatalog.from_workflows((ConnectionEntitySyncWorkflow,))
    async with await WorkflowEnvironment.start_time_skipping() as env:
        worker = build_default_worker(
            client=env.client,
            activity_handlers=(stub,),
            workflow_catalog=catalog,
            passthrough_modules=ENERGY_PASSTHROUGH_MODULES,
        )
        async with worker:
            inp = ConnectionEntitySyncInput(
                connection_id="ig_conn_dup",
                connection_entity_id="ig_ent_dup",
                trigger_type="MANUAL",
                correlation_id="corr-dup-1",
            )
            h1 = await env.client.start_workflow(
                ConnectionEntitySyncWorkflow.run,
                inp,
                id="sync:dedup:1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            )
            h2 = await env.client.start_workflow(
                ConnectionEntitySyncWorkflow.run,
                inp,
                id="sync:dedup:1",
                task_queue=WorkflowTaskQueue.DEFAULT.value,
                id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            )
            r1 = await h1.result()
            r2 = await h2.result()
            assert r1.sync_run_id == r2.sync_run_id
            assert len(stub.received_inputs) == 1

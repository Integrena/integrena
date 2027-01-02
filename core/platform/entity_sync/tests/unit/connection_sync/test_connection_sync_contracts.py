"""Domain-agnostic Root-1 unit tests for platform.ConnectionEntitySyncWorkflow contracts."""

from __future__ import annotations

import pytest

from entity_sync import (
    DEFAULT_MAX_SYNC_CHUNKS_PER_GENERATION,
    ENTITY_INITIAL_PUSH_WORKFLOW_SEGMENT,
    WORKFLOW_CONNECTION_ENTITY_SYNC,
    ConnectionEntitySyncInput,
    ConnectionEntitySyncOutcomeDto,
    build_entity_initial_push_workflow_id,
    entity_initial_push_workflow_id_prefix,
)
from entity_sync.connection_sync.workflow import _resolve_sync_task_queue
from temporal.contracts import WorkflowTaskQueue


@pytest.mark.unit
def test_connection_sync_input_rejects_invalid_bounds() -> None:
    valid = ConnectionEntitySyncInput(
        connection_id="ig_con_1",
        connection_entity_id="ig_ent_1",
        trigger_type="MANUAL",
        correlation_id="corr-1",
    )
    assert valid.max_chunks_per_generation == DEFAULT_MAX_SYNC_CHUNKS_PER_GENERATION
    assert WORKFLOW_CONNECTION_ENTITY_SYNC == "platform.ConnectionEntitySyncWorkflow"

    with pytest.raises(ValueError, match="max_chunks_per_generation"):
        ConnectionEntitySyncInput(
            connection_id="ig_con_1",
            connection_entity_id="ig_ent_1",
            trigger_type="MANUAL",
            correlation_id="corr-1",
            max_chunks_per_generation=0,
        )

    with pytest.raises(ValueError, match="prior_records_synced"):
        ConnectionEntitySyncInput(
            connection_id="ig_con_1",
            connection_entity_id="ig_ent_1",
            trigger_type="MANUAL",
            correlation_id="corr-1",
            prior_records_synced=-1,
        )


@pytest.mark.unit
def test_resolve_sync_task_queue_routes_valid_egress_prefix() -> None:
    default_cmd = ConnectionEntitySyncInput(
        connection_id="ig_con_1",
        connection_entity_id="ig_ent_1",
        trigger_type="SCHEDULED",
        correlation_id="corr-2",
        egress_task_queue="invalid-queue",
    )
    assert _resolve_sync_task_queue(default_cmd) == WorkflowTaskQueue.DEFAULT.value

    egress_cmd = ConnectionEntitySyncInput(
        connection_id="ig_con_1",
        connection_entity_id="ig_ent_1",
        trigger_type="SCHEDULED",
        correlation_id="corr-3",
        egress_task_queue="egress.app-a",
    )
    assert _resolve_sync_task_queue(egress_cmd) == "egress.app-a"


@pytest.mark.unit
def test_connection_sync_outcome_carries_continuation_cursor() -> None:
    outcome = ConnectionEntitySyncOutcomeDto(
        sync_run_id="ig_syn_1",
        connection_id="ig_con_1",
        connection_entity_id="ig_ent_1",
        status="RUNNING",
        records_fetched=500,
        records_synced=498,
        records_failed=2,
        next_cursor="cursor-page-2",
        trace_id="ig_trc_1",
        has_more=True,
    )
    assert outcome.has_more is True
    assert outcome.next_cursor == "cursor-page-2"
    assert outcome.trace_id == "ig_trc_1"


@pytest.mark.unit
def test_initial_push_workflow_id_builders_share_single_prefix_contract() -> None:
    prefix = entity_initial_push_workflow_id_prefix("WIDGET")
    assert prefix == f"entity-sync:{ENTITY_INITIAL_PUSH_WORKFLOW_SEGMENT}:widget:"
    wf_id = build_entity_initial_push_workflow_id(
        entity_type="WIDGET", route_id="ig_esr_1", origin_trace_id="ig_trc_1"
    )
    assert wf_id == "entity-sync:initial-push:widget:ig_esr_1:ig_trc_1"
    assert wf_id.startswith(prefix)

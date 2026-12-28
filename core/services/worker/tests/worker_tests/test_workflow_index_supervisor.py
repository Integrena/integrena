"""Unit tests for worker ``WorkflowIndexSyncer`` eligibility rules."""

from __future__ import annotations

import pytest

from config import RuntimeSettings
from worker._workflow_index_supervisor import should_run_workflow_index_syncer
from worker.cli import WorkerCliOptions, WorkerMode, WorkerTierOption


@pytest.mark.unit
def test_syncer_runs_only_on_dedicated_default_or_all_workers() -> None:
    dedicated = RuntimeSettings.from_env(
        {"INTEGRENA_ENV": "local", "INTEGRENA_TENANCY_MODE": "dedicated"}
    )
    shared = RuntimeSettings.from_env(
        {"INTEGRENA_ENV": "local", "INTEGRENA_TENANCY_MODE": "multi_tenant"}
    )

    assert (
        should_run_workflow_index_syncer(
            settings=dedicated,
            options=WorkerCliOptions(mode=WorkerMode.TEMPORAL, tier=WorkerTierOption.ALL),
        )
        is True
    )
    assert (
        should_run_workflow_index_syncer(
            settings=dedicated,
            options=WorkerCliOptions(mode=WorkerMode.TEMPORAL, tier=WorkerTierOption.DEFAULT),
        )
        is True
    )
    assert (
        should_run_workflow_index_syncer(
            settings=dedicated,
            options=WorkerCliOptions(mode=WorkerMode.TEMPORAL, tier=WorkerTierOption.CRITICAL),
        )
        is False
    )
    assert (
        should_run_workflow_index_syncer(
            settings=dedicated,
            options=WorkerCliOptions(mode=WorkerMode.TEMPORAL, tier=WorkerTierOption.BATCH),
        )
        is False
    )
    assert (
        should_run_workflow_index_syncer(
            settings=dedicated,
            options=WorkerCliOptions(
                mode=WorkerMode.TEMPORAL, tier=WorkerTierOption.DEFAULT, egress_slug="sap-isu"
            ),
        )
        is False
    )
    assert (
        should_run_workflow_index_syncer(
            settings=shared,
            options=WorkerCliOptions(mode=WorkerMode.TEMPORAL, tier=WorkerTierOption.ALL),
        )
        is False
    )

"""Unit tests for the reusable Layer-1 Open-Closed Workflow Contract Suite."""

from __future__ import annotations

from pathlib import Path

import pytest
from temporalio import workflow

from temporal.contracts import WorkflowCatalogEntryDto, WorkflowTaskQueue, WorkflowTriggerKind
from temporal.testing_contracts import (
    verify_golden_replay_coverage,
    verify_workflow_catalog_contracts,
)


@workflow.defn(name="sample.ValidWorkflow")
class _ValidWorkflow:
    @workflow.run
    async def run(self) -> None:
        return None


class _UndecoratedInvalidWorkflow:
    def run(self) -> None:
        return None


@pytest.mark.unit
def test_workflow_contract_suite_accepts_aligned_manifest() -> None:
    entry = WorkflowCatalogEntryDto(
        workflow_type="sample.ValidWorkflow",
        display_name="Valid Sample Workflow",
        trigger_kind=WorkflowTriggerKind.MANUAL,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description="Deterministic sample workflow.",
    )
    violations = verify_workflow_catalog_contracts(
        catalog_entries=(entry,),
        workflow_classes=(_ValidWorkflow,),
    )
    assert violations == ()


@pytest.mark.unit
def test_workflow_contract_suite_flags_invalid_workflow_declarations() -> None:
    dangling = WorkflowCatalogEntryDto(
        workflow_type="sample.MissingClassWorkflow",
        display_name="Missing",
        trigger_kind=WorkflowTriggerKind.SCHEDULED,
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        description="No registered class.",
    )
    violations = verify_workflow_catalog_contracts(
        catalog_entries=(dangling,),
        workflow_classes=(_UndecoratedInvalidWorkflow,),
    )
    codes = {v.code for v in violations}
    assert "MISSING_WORKFLOW_DEFN_DECORATOR" in codes
    assert "DANGLING_CATALOG_ENTRY" in codes


@pytest.mark.unit
def test_golden_replay_coverage_flags_missing_workflow_history(tmp_path: Path) -> None:
    (tmp_path / "valid.json").write_text(
        '{"events":[{"workflowExecutionStartedEventAttributes":{"workflowType":{"name":"sample.CoveredWorkflow"}}}]}',
        encoding="utf-8",
    )
    violations = verify_golden_replay_coverage(
        workflow_types=("sample.CoveredWorkflow", "sample.UncoveredWorkflow"),
        history_dir=tmp_path,
    )
    assert len(violations) == 1
    assert violations[0].code == "MISSING_GOLDEN_REPLAY_HISTORY"
    assert violations[0].workflow_type == "sample.UncoveredWorkflow"


@pytest.mark.unit
def test_workflow_contract_suite_flags_corrupt_metadata_histories(
    tmp_path: Path,
) -> None:
    entries = (
        WorkflowCatalogEntryDto(
            workflow_type=" ",
            display_name="Blank Type",
            trigger_kind=WorkflowTriggerKind.MANUAL,
            task_queue="default",
            description="Blank type",
        ),
        WorkflowCatalogEntryDto(
            workflow_type="sample.ValidWorkflow",
            display_name="",
            trigger_kind=WorkflowTriggerKind.MANUAL,
            task_queue="",
            description="",
        ),
        WorkflowCatalogEntryDto(
            workflow_type="sample.ValidWorkflow",
            display_name="Duplicate",
            trigger_kind=WorkflowTriggerKind.MANUAL,
            task_queue="default",
            description="Duplicate entry",
        ),
    )
    violations = verify_workflow_catalog_contracts(
        catalog_entries=entries,
        workflow_classes=(_ValidWorkflow,),
    )
    codes = {v.code for v in violations}
    assert {
        "EMPTY_WORKFLOW_TYPE",
        "EMPTY_DISPLAY_NAME",
        "EMPTY_DESCRIPTION",
        "EMPTY_TASK_QUEUE",
        "DUPLICATE_CATALOG_ENTRY",
    }.issubset(codes)

    (tmp_path / "broken.json").write_text("{not-json", encoding="utf-8")
    hist_violations = verify_golden_replay_coverage(
        workflow_types=("sample.ValidWorkflow",),
        history_dir=tmp_path,
    )
    assert any(v.code == "INVALID_GOLDEN_HISTORY_JSON" for v in hist_violations)
    assert any(
        v.code == "MISSING_HISTORY_DIR"
        for v in verify_golden_replay_coverage(
            workflow_types=("sample.ValidWorkflow",),
            history_dir=tmp_path / "nonexistent",
        )
    )

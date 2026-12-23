"""Pure unit tests for UseCaseSlice declarative merging on ModuleManifest."""

from __future__ import annotations

import pytest

from runtime import ActivityRegistrationSpec, CallableRef, ModuleManifest, UseCaseSlice
from runtime.entity_specs import (
    ColumnDataType,
    DeliveryWorkflowIdRule,
    EntityColumnSpec,
    EntityTableSpec,
    WorkflowPrefixPresentationRule,
)
from temporal.contracts import WorkflowCatalogEntryDto, WorkflowCategory, WorkflowTriggerKind


def _sample_spec(entity_key: str = "sample_commands") -> EntityTableSpec:
    return EntityTableSpec(
        entity_key=entity_key,
        label="Sample Commands",
        canonical_entity_type="SAMPLE_COMMAND",
        primary_key="id",
        table_name=entity_key,
        connection_scoped=False,
        columns=(EntityColumnSpec("id", "ID", ColumnDataType.STRING, primary=True),),
    )


def _sample_workflow(wf_type: str = "demo.SampleWorkflow") -> WorkflowCatalogEntryDto:
    return WorkflowCatalogEntryDto(
        workflow_type=wf_type,
        display_name="Sample Workflow",
        category=WorkflowCategory.BUSINESS,
        trigger_kind=WorkflowTriggerKind.WEBHOOK,
        task_queue="default",
        description="Demo workflow.",
    )


def test_module_manifest_merges_use_case_slices_cleanly() -> None:
    spec = _sample_spec()
    slc = UseCaseSlice(
        name="sample_slice",
        workflows=(_sample_workflow(),),
        workflow_classes=(CallableRef("demo.use_cases.sample.workflow", "SampleWorkflow"),),
        activity_registrations=(
            ActivityRegistrationSpec(
                CallableRef("demo.use_cases.sample.wiring", "build_activities"),
                name="sample",
            ),
        ),
        api_routers=(CallableRef("demo.use_cases.sample.routes", "router"),),
        passthrough_modules=("demo.use_cases.sample.contracts",),
        entity_table_specs=(spec,),
        delivery_workflow_id_rules=(
            DeliveryWorkflowIdRule(
                source_ref_types=frozenset({"SAMPLE_CMD"}),
                direct_correlation_prefixes=("sample:",),
            ),
        ),
        workflow_presentation_rules=(
            WorkflowPrefixPresentationRule(prefix="sample:", trigger_label="Sample"),
        ),
        non_pii_delivery_source_ref_types=frozenset({"SAMPLE_CMD"}),
        webhook_command_workflows=frozenset({"demo.SampleWorkflow"}),
        group_signal_names=frozenset({"cancel_sample"}),
    )

    manifest = ModuleManifest(
        name="demo",
        passthrough_modules=("demo.domain.models", "demo.use_cases.sample.contracts"),
        use_case_slices=(slc,),
    )

    assert len(manifest.workflows) == 1
    assert manifest.workflows[0].workflow_type == "demo.SampleWorkflow"
    assert len(manifest.workflow_classes) == 1
    assert len(manifest.activity_registrations) == 1
    assert len(manifest.api_routers) == 1
    assert manifest.passthrough_modules == ("demo.domain.models", "demo.use_cases.sample.contracts")
    assert manifest.entity_table_specs == (spec,)
    assert manifest.entities == ()
    assert manifest.non_pii_delivery_source_ref_types == frozenset({"SAMPLE_CMD"})
    assert manifest.webhook_command_workflows == frozenset({"demo.SampleWorkflow"})
    assert manifest.group_signal_names == frozenset({"cancel_sample"})


def test_module_manifest_rejects_duplicate_use_case_slice_names() -> None:
    with pytest.raises(ValueError, match="duplicate use_case_slice"):
        ModuleManifest(
            name="demo",
            use_case_slices=(UseCaseSlice(name="dup"), UseCaseSlice(name="dup")),
        )


def test_module_manifest_rejects_duplicate_non_connection_scoped_entity_specs() -> None:
    with pytest.raises(ValueError, match="duplicate entity_table_spec"):
        ModuleManifest(
            name="demo",
            use_case_slices=(
                UseCaseSlice(name="slice_a", entity_table_specs=(_sample_spec("shared_key"),)),
                UseCaseSlice(name="slice_b", entity_table_specs=(_sample_spec("shared_key"),)),
            ),
        )


def test_module_manifest_rejects_duplicate_workflow_types_across_slices() -> None:
    with pytest.raises(ValueError, match="duplicate workflow_type"):
        ModuleManifest(
            name="demo",
            use_case_slices=(
                UseCaseSlice(name="slice_a", workflows=(_sample_workflow("demo.SharedWf"),)),
                UseCaseSlice(name="slice_b", workflows=(_sample_workflow("demo.SharedWf"),)),
            ),
        )


def test_use_case_slice_validates_name_pattern() -> None:
    with pytest.raises(ValueError, match=r"Invalid UseCaseSlice\.name"):
        UseCaseSlice(name="123 invalid!")

"""Unit tests for the Open-Closed Energy workflow pipeline enricher registry and catalog shapes."""

from __future__ import annotations

from types import MappingProxyType

from energy.data.read_models._enricher_bulk_extract import _extract_parent_correlation_from_child_wf
from energy.data.read_models.workflow_enricher import ENERGY_WORKFLOW_ENRICHER_REGISTRY
from energy.domain.catalog import ENERGY_WORKFLOW_CATALOG
from temporal import WorkflowPipelineStages

_EXPECTED_ENRICHER_WORKFLOW_TYPES: frozenset[str] = frozenset(
    {
        "energy.InstantaneousHesdbProfileReadWorkflow",
        "energy.InstantaneousHesdbProfileResponseWorkflow",
        "energy.InstantaneousMeterProfileReadWorkflow",
        "energy.InstantaneousMeterProfileResponseWorkflow",
        "energy.DailyLoadHesdbProfileReadWorkflow",
        "energy.DailyLoadHesdbProfileResponseWorkflow",
        "energy.DailyLoadMeterProfileReadWorkflow",
        "energy.DailyLoadMeterProfileResponseWorkflow",
        "energy.DeltaLoadHesdbProfileReadWorkflow",
        "energy.DeltaLoadHesdbProfileResponseWorkflow",
        "energy.DeltaLoadMeterProfileReadWorkflow",
        "energy.DeltaLoadMeterProfileResponseWorkflow",
        "energy.BillingHesdbProfileReadWorkflow",
        "energy.BillingHesdbProfileResponseWorkflow",
        "energy.BillingMeterProfileReadWorkflow",
        "energy.BillingMeterProfileResponseWorkflow",
        "energy.ProfileReadExpirySweepWorkflow",
        "energy.MdmHesExtractWorkflow",
        "energy.HesVendorExtractChildWorkflow",
        "energy.RemoteDisconnectBatchWorkflow",
        "energy.OutageEscalationSweepWorkflow",
        "energy.MeterAssetSyncWorkflow",
        "energy.ServiceOrderSyncWorkflow",
        "energy.WorkOrderSyncWorkflow",
    }
)


def test_energy_workflow_enricher_registry_is_immutable_mapping_proxy() -> None:
    assert isinstance(ENERGY_WORKFLOW_ENRICHER_REGISTRY, MappingProxyType)


def test_energy_workflow_enricher_registry_covers_all_specialized_workflows() -> None:
    assert set(ENERGY_WORKFLOW_ENRICHER_REGISTRY.keys()) == _EXPECTED_ENRICHER_WORKFLOW_TYPES


def test_energy_catalog_declares_accurate_pipeline_stage_shapes() -> None:
    by_type = {entry.workflow_type: entry for entry in ENERGY_WORKFLOW_CATALOG}

    assert (
        by_type["energy.ConnectionEntitySyncWorkflow"].pipeline_stages
        is WorkflowPipelineStages.INBOUND_PROCESS
    )
    assert (
        by_type["energy.OutageEscalationSweepWorkflow"].pipeline_stages
        is WorkflowPipelineStages.PROCESS_OUTBOUND
    )
    assert (
        by_type["energy.MdmHesExtractWorkflow"].pipeline_stages
        is WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND
    )
    assert (
        by_type["energy.RemoteDisconnectBatchWorkflow"].pipeline_stages
        is WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND
    )
    assert (
        by_type["energy.MeterAssetSyncWorkflow"].pipeline_stages
        is WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND
    )
    assert (
        by_type["energy.WorkOrderSyncWorkflow"].pipeline_stages
        is WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND
    )


def test_extract_parent_correlation_from_child_extract_workflow_id() -> None:
    assert (
        _extract_parent_correlation_from_child_wf("ext-2026-001:hes:landis_gyr") == "ext-2026-001"
    )
    assert _extract_parent_correlation_from_child_wf("ext-2026-001") is None

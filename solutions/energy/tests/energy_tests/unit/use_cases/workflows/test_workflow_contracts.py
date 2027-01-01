"""Auto-discovered Energy Workflow Contract Gate enforcing catalog metadata and golden replay coverage."""

from __future__ import annotations

from pathlib import Path

import pytest

from energy.manifest import build_module
from entity_sync import ConnectionEntitySyncWorkflow, EntityInitialPushWorkflow
from runtime.api import compose_api_module_catalog
from seedwork import resolve_callable_ref
from temporal import resolve_workflow_type_name
from temporal.testing_contracts import (
    verify_golden_replay_coverage,
    verify_workflow_catalog_contracts,
)

_REPO_ROOT = Path(__file__).resolve().parents[7]
_GOLDEN_HISTORY_DIR = _REPO_ROOT / "apps" / "gridtwin" / "tests" / "fixtures" / "temporal_histories"
_EXEMPT_INTERNAL_CHILD_WORKFLOWS: frozenset[str] = frozenset(
    {
        "energy.HesVendorExtractChildWorkflow",
        "platform.EntityInitialPushWorkflow",
    }
)


def _load_energy_workflow_classes() -> tuple[type[object], ...]:
    manifest = build_module()
    refs = list(manifest.workflow_classes)
    for ucs in manifest.use_case_slices:
        refs.extend(ucs.workflow_classes)
    classes: list[type[object]] = [ConnectionEntitySyncWorkflow, EntityInitialPushWorkflow]
    for ref in refs:
        resolved = resolve_callable_ref(ref).unwrap()
        assert isinstance(resolved, type), f"Expected workflow class for {ref}"
        classes.append(resolved)
    return tuple(classes)


@pytest.mark.unit
def test_all_energy_workflows_satisfy_layer1_catalog_contract() -> None:
    manifest = build_module()
    catalog = compose_api_module_catalog((manifest,))
    workflow_classes = _load_energy_workflow_classes()

    violations = verify_workflow_catalog_contracts(
        catalog_entries=catalog.workflow_catalog,
        workflow_classes=workflow_classes,
        exempt_internal_types=_EXEMPT_INTERNAL_CHILD_WORKFLOWS,
    )
    assert not violations, "Energy workflow catalog contract violations:\n" + "\n".join(
        f"[{v.code}] {v.workflow_type}: {v.message}" for v in violations
    )


@pytest.mark.unit
def test_all_energy_workflows_have_archived_golden_replay_histories() -> None:
    workflow_classes = _load_energy_workflow_classes()
    workflow_types: list[str] = []
    for cls in workflow_classes:
        resolved = resolve_workflow_type_name(cls)
        assert resolved is not None, f"Missing @workflow.defn on {cls.__name__}"
        workflow_types.append(resolved)
    violations = verify_golden_replay_coverage(
        workflow_types=workflow_types,
        history_dir=_GOLDEN_HISTORY_DIR,
    )
    assert not violations, "Energy golden replay history gaps:\n" + "\n".join(
        f"[{v.code}] {v.workflow_type}: {v.message}" for v in violations
    )

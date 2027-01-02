"""Reusable Layer-1 Open-Closed Workflow Contract Suite for current and future solutions."""

from __future__ import annotations

import inspect
import json
from collections.abc import Iterable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from pathlib import Path

from temporal.contracts import WorkflowCatalogEntryDto, WorkflowTriggerKind
from temporal.registry import resolve_workflow_type_name


@dataclass(frozen=True, slots=True)
class WorkflowContractViolation:
    """One deterministic contract violation discovered across registered workflows."""

    workflow_type: str
    code: str
    message: str


def _has_temporal_run_method(workflow_cls: type[object]) -> bool:
    for _, member in inspect.getmembers(workflow_cls):
        if getattr(member, "__temporal_workflow_run", False) or getattr(
            member, "__temporal_workflow_definition", False
        ):
            return True
    return inspect.iscoroutinefunction(getattr(workflow_cls, "run", None))


_STREAM_DIRECT_TASK_QUEUE = "stream-direct"


def verify_workflow_catalog_contracts(
    *,
    catalog_entries: Sequence[WorkflowCatalogEntryDto],
    workflow_classes: Iterable[type[object]],
    exempt_internal_types: AbstractSet[str] = frozenset(),
) -> tuple[WorkflowContractViolation, ...]:
    """Validate declarative catalog metadata and 1:1 alignment with registered workflow classes."""
    violations: list[WorkflowContractViolation] = []
    seen_catalog_types: set[str] = set()
    covered_run_types: set[str] = set()
    declared_extra_run_types: list[tuple[str, str]] = []
    stream_direct_types: set[str] = set()

    for entry in catalog_entries:
        wf_type = entry.workflow_type.strip()
        if not wf_type:
            violations.append(
                WorkflowContractViolation(
                    workflow_type="<empty>",
                    code="EMPTY_WORKFLOW_TYPE",
                    message="WorkflowCatalogEntryDto.workflow_type must be non-empty.",
                )
            )
            continue
        if wf_type in seen_catalog_types:
            violations.append(
                WorkflowContractViolation(
                    workflow_type=wf_type,
                    code="DUPLICATE_CATALOG_ENTRY",
                    message=f"Workflow type '{wf_type}' is declared multiple times in catalog.",
                )
            )
        seen_catalog_types.add(wf_type)
        covered_run_types.add(wf_type)
        for extra_type in entry.run_workflow_types:
            clean_extra = extra_type.strip()
            if clean_extra:
                covered_run_types.add(clean_extra)
                declared_extra_run_types.append((wf_type, clean_extra))
        if entry.task_queue.strip() == _STREAM_DIRECT_TASK_QUEUE:
            stream_direct_types.add(wf_type)
        if not entry.display_name.strip():
            violations.append(
                WorkflowContractViolation(
                    workflow_type=wf_type,
                    code="EMPTY_DISPLAY_NAME",
                    message=f"Workflow '{wf_type}' must declare a non-empty display_name.",
                )
            )
        if not entry.description.strip():
            violations.append(
                WorkflowContractViolation(
                    workflow_type=wf_type,
                    code="EMPTY_DESCRIPTION",
                    message=f"Workflow '{wf_type}' must declare a non-empty description.",
                )
            )
        if not entry.task_queue.strip():
            violations.append(
                WorkflowContractViolation(
                    workflow_type=wf_type,
                    code="EMPTY_TASK_QUEUE",
                    message=f"Workflow '{wf_type}' must declare a non-empty task_queue.",
                )
            )
        if not isinstance(entry.trigger_kind, WorkflowTriggerKind) or any(
            not isinstance(kind, WorkflowTriggerKind) for kind in entry.resolved_trigger_kinds
        ):
            violations.append(
                WorkflowContractViolation(
                    workflow_type=wf_type,
                    code="INVALID_TRIGGER_KIND",
                    message=f"Workflow '{wf_type}' has invalid trigger_kind or trigger_kinds.",
                )
            )

    registered_types: set[str] = set()
    for cls in workflow_classes:
        resolved_name = resolve_workflow_type_name(cls)
        if resolved_name is None or not resolved_name.strip():
            violations.append(
                WorkflowContractViolation(
                    workflow_type=cls.__name__,
                    code="MISSING_WORKFLOW_DEFN_DECORATOR",
                    message=(
                        f"Workflow class '{cls.__name__}' is missing @workflow.defn decoration."
                    ),
                )
            )
            continue
        wf_type = resolved_name.strip()
        if wf_type in registered_types:
            continue
        registered_types.add(wf_type)
        if not _has_temporal_run_method(cls):
            violations.append(
                WorkflowContractViolation(
                    workflow_type=wf_type,
                    code="MISSING_ASYNC_RUN_METHOD",
                    message=f"Workflow class '{cls.__name__}' lacks an async run() entrypoint.",
                )
            )
        if wf_type not in covered_run_types and wf_type not in exempt_internal_types:
            violations.append(
                WorkflowContractViolation(
                    workflow_type=wf_type,
                    code="UNDECLARED_WORKFLOW_IN_CATALOG",
                    message=(
                        f"Registered workflow '{wf_type}' is missing from workflow_catalog "
                        "(or exempt_internal_types)."
                    ),
                )
            )

    for catalog_type in sorted(seen_catalog_types):
        if catalog_type not in registered_types and catalog_type not in stream_direct_types:
            violations.append(
                WorkflowContractViolation(
                    workflow_type=catalog_type,
                    code="DANGLING_CATALOG_ENTRY",
                    message=(
                        f"Catalog workflow '{catalog_type}' has no matching registered workflow class."
                    ),
                )
            )
    for owner_type, extra_run_type in declared_extra_run_types:
        if extra_run_type not in registered_types:
            violations.append(
                WorkflowContractViolation(
                    workflow_type=extra_run_type,
                    code="DANGLING_RUN_WORKFLOW_TYPE",
                    message=(
                        f"Catalog workflow '{owner_type}' declares run_workflow_type "
                        f"'{extra_run_type}' with no matching registered workflow class."
                    ),
                )
            )

    return tuple(violations)


def _extract_started_workflow_types(history_path: Path) -> set[str]:
    payload: object = json.loads(history_path.read_text(encoding="utf-8"))
    if not isinstance(payload, Mapping):
        raise ValueError("Golden history root must be a JSON object.")
    events = payload.get("events")
    if not isinstance(events, list):
        raise ValueError("Golden history JSON must contain an 'events' list.")
    found: set[str] = set()
    for event in events:
        if not isinstance(event, Mapping):
            continue
        attrs = event.get("workflowExecutionStartedEventAttributes")
        if not isinstance(attrs, Mapping):
            continue
        wf_type_obj = attrs.get("workflowType")
        if isinstance(wf_type_obj, Mapping):
            name = wf_type_obj.get("name")
            if isinstance(name, str) and name.strip():
                found.add(name.strip())
    return found


def verify_golden_replay_coverage(
    *,
    workflow_types: Iterable[str],
    history_dir: Path,
) -> tuple[WorkflowContractViolation, ...]:
    """Assert every registered workflow type has a valid archived golden replay JSON history."""
    if not history_dir.is_dir():
        return (
            WorkflowContractViolation(
                workflow_type="*",
                code="MISSING_HISTORY_DIR",
                message=f"Golden replay history directory does not exist: {history_dir}",
            ),
        )
    violations: list[WorkflowContractViolation] = []
    covered_types: set[str] = set()
    for path in sorted(history_dir.glob("*.json")):
        try:
            covered_types.update(_extract_started_workflow_types(path))
        except (OSError, ValueError) as exc:
            violations.append(
                WorkflowContractViolation(
                    workflow_type=path.name,
                    code="INVALID_GOLDEN_HISTORY_JSON",
                    message=f"Golden replay fixture '{path.name}' is unreadable or invalid: {exc}",
                )
            )
    for wf_type in sorted({wt.strip() for wt in workflow_types if wt.strip()}):
        if wf_type not in covered_types:
            violations.append(
                WorkflowContractViolation(
                    workflow_type=wf_type,
                    code="MISSING_GOLDEN_REPLAY_HISTORY",
                    message=(
                        f"Workflow '{wf_type}' has no archived golden replay history in "
                        f"'{history_dir.name}'."
                    ),
                )
            )
    return tuple(violations)


__all__ = [
    "WorkflowContractViolation",
    "verify_golden_replay_coverage",
    "verify_workflow_catalog_contracts",
]

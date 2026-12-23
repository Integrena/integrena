"""Declarative UseCaseSlice bundle for one-line vertical slice registration on ModuleManifest."""

from __future__ import annotations

import re
from dataclasses import dataclass

from policies import PolicyTypeDescriptor
from runtime._manifest_specs import ActivityRegistrationSpec, StreamTriggerSpec
from runtime.entity_specs import (
    DeliveryWorkflowIdRule,
    EntityTableSpec,
    WorkflowPrefixPresentationRule,
)
from seedwork import CallableRef
from temporal.contracts import WorkflowCatalogEntryDto

_SLICE_NAME_RE = re.compile(r"\A[a-z][a-z0-9_-]{0,63}\Z")


@dataclass(frozen=True)
class UseCaseSlice:
    """Self-contained declarative registration bundle for one vertical use-case slice.

    Each business vertical slice (e.g., ``use_cases/order_intake`` or ``use_cases/reference_catalog``)
    exports a single ``UseCaseSlice`` constant so ``ModuleManifest`` registers all of its
    workflows, activities, passthrough modules, API routers, policies, entity specs, and
    operations presentation rules in one line.
    """

    name: str
    workflows: tuple[WorkflowCatalogEntryDto, ...] = ()
    workflow_classes: tuple[CallableRef, ...] = ()
    activity_registrations: tuple[ActivityRegistrationSpec, ...] = ()
    api_routers: tuple[CallableRef, ...] = ()
    passthrough_modules: tuple[str, ...] = ()
    stream_triggers: tuple[StreamTriggerSpec, ...] = ()
    policy_type_descriptors: tuple[PolicyTypeDescriptor, ...] = ()
    entity_table_specs: tuple[EntityTableSpec, ...] = ()
    delivery_workflow_id_rules: tuple[DeliveryWorkflowIdRule, ...] = ()
    workflow_presentation_rules: tuple[WorkflowPrefixPresentationRule, ...] = ()
    non_pii_delivery_source_ref_types: frozenset[str] = frozenset()
    webhook_command_workflows: frozenset[str] = frozenset()
    group_signal_names: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        clean_name = self.name.strip().lower()
        if not clean_name or _SLICE_NAME_RE.fullmatch(clean_name) is None:
            raise ValueError(
                f"Invalid UseCaseSlice.name '{self.name}': "
                "expected lowercase identifier matching ^[a-z][a-z0-9_-]{0,63}$."
            )
        object.__setattr__(self, "name", clean_name)
        object.__setattr__(
            self,
            "passthrough_modules",
            tuple(m.strip() for m in self.passthrough_modules if m.strip()),
        )
        object.__setattr__(
            self,
            "non_pii_delivery_source_ref_types",
            frozenset(
                r.strip().upper() for r in self.non_pii_delivery_source_ref_types if r.strip()
            ),
        )
        object.__setattr__(
            self,
            "webhook_command_workflows",
            frozenset(w.strip() for w in self.webhook_command_workflows if w.strip()),
        )
        object.__setattr__(
            self,
            "group_signal_names",
            frozenset(s.strip() for s in self.group_signal_names if s.strip()),
        )


__all__ = ["UseCaseSlice"]

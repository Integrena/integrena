"""Pure declarative module manifest contracts (zero FastAPI, worker, pubsub, or Alembic imports)."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType

from authz import CapabilityDescriptor, RoleDefinitionDTO
from connections import PipelineGraphSpec
from policies import PolicyTypeDescriptor
from runtime._manifest_specs import ActivityRegistrationSpec, StreamTriggerSpec
from runtime._overlay_manifests import (
    CompositeFkOverlaySpec,
    ControlMigrationsManifest,
    ScopedPartialIndexOverlaySpec,
    ScopedUniqueOverlaySpec,
    TenantTableOverlaySpec,
)
from runtime._use_case_slice import UseCaseSlice
from runtime.entity_specs import (
    DeliveryWorkflowIdRule,
    EntityTableSpec,
    OrphanCheckRule,
    WorkflowPrefixPresentationRule,
)
from seedwork import CallableRef
from temporal.contracts import WorkflowCatalogEntryDto

_MODULE_NAME_RE = re.compile(r"\A[a-z][a-z0-9_-]{0,63}\Z")
_ENTITY_KEY_RE = re.compile(r"\A[a-z][a-z0-9_-]{0,63}\Z")
_EMPTY_MAPPINGS: Mapping[tuple[str, str], str] = MappingProxyType({})
_EMPTY_LINK_TEMPLATES: Mapping[str, str] = MappingProxyType({})


@dataclass(frozen=True)
class EntityDefinition:
    """Metadata-only declaration of a normalized domain entity owned by a solution or app."""

    entity_key: str
    canonical_type: str
    label: str
    table_name: str | None = None
    pii_columns: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        clean_key = self.entity_key.strip().lower()
        if not clean_key or _ENTITY_KEY_RE.fullmatch(clean_key) is None:
            raise ValueError(
                f"Invalid EntityDefinition.entity_key '{self.entity_key}': "
                "expected lowercase identifier matching ^[a-z][a-z0-9_-]{0,63}$."
            )
        clean_canonical = self.canonical_type.strip().upper()
        if not clean_canonical:
            raise ValueError("EntityDefinition.canonical_type must be non-empty.")
        clean_label = self.label.strip()
        if not clean_label:
            raise ValueError("EntityDefinition.label must be non-empty.")
        clean_table = self.table_name.strip() if self.table_name is not None else None
        if clean_table == "":
            raise ValueError("EntityDefinition.table_name cannot be blank when provided.")
        clean_pii = frozenset(col.strip() for col in self.pii_columns if col.strip())
        object.__setattr__(self, "entity_key", clean_key)
        object.__setattr__(self, "canonical_type", clean_canonical)
        object.__setattr__(self, "label", clean_label)
        object.__setattr__(self, "table_name", clean_table)
        object.__setattr__(self, "pii_columns", clean_pii)


@dataclass(frozen=True)
class ModuleManifest:
    """Container-safe declarative manifest for one pluggable solution or SaaS app."""

    name: str
    display_title: str | None = None
    entities: tuple[EntityDefinition, ...] = ()
    source_entity_mappings: Mapping[tuple[str, str], str] = field(
        default_factory=lambda: _EMPTY_MAPPINGS
    )
    allowed_connection_categories: frozenset[str] = frozenset()
    non_pii_delivery_source_ref_types: frozenset[str] = frozenset()
    workflows: tuple[WorkflowCatalogEntryDto, ...] = ()
    webhook_command_workflows: frozenset[str] = frozenset()
    passthrough_modules: tuple[str, ...] = ()
    stream_triggers: tuple[StreamTriggerSpec, ...] = ()
    pipeline_specs: tuple[PipelineGraphSpec, ...] = ()
    policy_type_descriptors: tuple[PolicyTypeDescriptor, ...] = ()
    capability_descriptors: tuple[CapabilityDescriptor, ...] = ()
    role_definitions: tuple[RoleDefinitionDTO, ...] = ()
    egress_connection_categories: frozenset[str] = frozenset()
    notification_link_templates: Mapping[str, str] = field(
        default_factory=lambda: _EMPTY_LINK_TEMPLATES
    )
    default_replay_workflow_name: str | None = None
    default_connection_sync_workflow_name: str | None = None
    api_routers: tuple[CallableRef, ...] = ()
    api_providers_factory: CallableRef | None = None
    replay_processors_factory: CallableRef | None = None
    entity_table_specs: tuple[EntityTableSpec, ...] = ()
    orphan_check_rules: tuple[OrphanCheckRule, ...] = ()
    delivery_workflow_id_rules: tuple[DeliveryWorkflowIdRule, ...] = ()
    workflow_presentation_rules: tuple[WorkflowPrefixPresentationRule, ...] = ()
    group_signal_names: frozenset[str] = frozenset()
    workflow_classes: tuple[CallableRef, ...] = ()
    activity_registrations: tuple[ActivityRegistrationSpec, ...] = ()
    startup_validators: tuple[CallableRef, ...] = ()
    tables_loader: CallableRef | None = None
    migrations_dir: Path | None = None
    tenant_overlay_specs: tuple[TenantTableOverlaySpec, ...] = ()
    use_case_slices: tuple[UseCaseSlice, ...] = ()

    def _merge_use_case_slices(self, clean_name: str) -> None:
        if not self.use_case_slices:
            return
        seen_slices: set[str] = set()
        workflows = list(self.workflows)
        workflow_classes = list(self.workflow_classes)
        activity_registrations = list(self.activity_registrations)
        api_routers = list(self.api_routers)
        passthrough = list(self.passthrough_modules)
        seen_passthrough = set(passthrough)
        stream_triggers = list(self.stream_triggers)
        policy_descriptors = list(self.policy_type_descriptors)
        entity_specs = list(self.entity_table_specs)
        delivery_rules = list(self.delivery_workflow_id_rules)
        presentation_rules = list(self.workflow_presentation_rules)
        non_pii_refs = set(self.non_pii_delivery_source_ref_types)
        webhook_wfs = set(self.webhook_command_workflows)
        group_signals = set(self.group_signal_names)
        for slc in self.use_case_slices:
            if slc.name in seen_slices:
                raise ValueError(
                    f"Module '{clean_name}' declared duplicate use_case_slice '{slc.name}'."
                )
            seen_slices.add(slc.name)
            workflows.extend(slc.workflows)
            workflow_classes.extend(slc.workflow_classes)
            activity_registrations.extend(slc.activity_registrations)
            api_routers.extend(slc.api_routers)
            for mod in slc.passthrough_modules:
                if mod not in seen_passthrough:
                    seen_passthrough.add(mod)
                    passthrough.append(mod)
            stream_triggers.extend(slc.stream_triggers)
            policy_descriptors.extend(slc.policy_type_descriptors)
            entity_specs.extend(slc.entity_table_specs)
            delivery_rules.extend(slc.delivery_workflow_id_rules)
            presentation_rules.extend(slc.workflow_presentation_rules)
            non_pii_refs.update(slc.non_pii_delivery_source_ref_types)
            webhook_wfs.update(slc.webhook_command_workflows)
            group_signals.update(slc.group_signal_names)
        object.__setattr__(self, "workflows", tuple(workflows))
        object.__setattr__(self, "workflow_classes", tuple(workflow_classes))
        object.__setattr__(self, "activity_registrations", tuple(activity_registrations))
        object.__setattr__(self, "api_routers", tuple(api_routers))
        object.__setattr__(self, "passthrough_modules", tuple(passthrough))
        object.__setattr__(self, "stream_triggers", tuple(stream_triggers))
        object.__setattr__(self, "policy_type_descriptors", tuple(policy_descriptors))
        object.__setattr__(self, "entity_table_specs", tuple(entity_specs))
        object.__setattr__(self, "delivery_workflow_id_rules", tuple(delivery_rules))
        object.__setattr__(self, "workflow_presentation_rules", tuple(presentation_rules))
        object.__setattr__(self, "non_pii_delivery_source_ref_types", frozenset(non_pii_refs))
        object.__setattr__(self, "webhook_command_workflows", frozenset(webhook_wfs))
        object.__setattr__(self, "group_signal_names", frozenset(group_signals))

    def __post_init__(self) -> None:
        clean_name = self.name.strip().lower()
        if not clean_name or _MODULE_NAME_RE.fullmatch(clean_name) is None:
            raise ValueError(
                f"Invalid ModuleManifest.name '{self.name}': "
                "expected lowercase identifier matching ^[a-z][a-z0-9_-]{0,63}$."
            )
        self._merge_use_case_slices(clean_name)
        clean_title: str | None = None
        if self.display_title is not None:
            clean_title = self.display_title.strip()
            if not clean_title:
                raise ValueError(f"Module '{clean_name}' declared an empty display_title.")

        if self.entities and self.entity_table_specs:
            raise ValueError(
                f"Module '{clean_name}' must declare either 'entity_table_specs' or "
                "'entities', not both (entities are auto-derived from entity_table_specs)."
            )
        effective_entities = (
            tuple(
                EntityDefinition(
                    entity_key=spec.entity_key,
                    canonical_type=spec.canonical_entity_type,
                    label=spec.label,
                    table_name=spec.table_name,
                    pii_columns=frozenset(col.key for col in spec.columns if col.pii),
                )
                for spec in self.entity_table_specs
                if spec.connection_scoped
            )
            if self.entity_table_specs
            else self.entities
        )
        object.__setattr__(self, "entities", effective_entities)

        seen_entity_keys: set[str] = set()
        for entity in effective_entities:
            if entity.entity_key in seen_entity_keys:
                raise ValueError(
                    f"Module '{clean_name}' declared duplicate entity_key '{entity.entity_key}'."
                )
            seen_entity_keys.add(entity.entity_key)

        seen_spec_keys: set[str] = set()
        for spec in self.entity_table_specs:
            if spec.entity_key in seen_spec_keys:
                raise ValueError(
                    f"Module '{clean_name}' declared duplicate entity_table_spec '{spec.entity_key}'."
                )
            seen_spec_keys.add(spec.entity_key)

        seen_wf_types: set[str] = set()
        for wf in self.workflows:
            if wf.workflow_type in seen_wf_types:
                raise ValueError(
                    f"Module '{clean_name}' declared duplicate workflow_type '{wf.workflow_type}'."
                )
            seen_wf_types.add(wf.workflow_type)

        seen_triggers: set[str] = set()
        for trigger in self.stream_triggers:
            if trigger.trigger_name in seen_triggers:
                raise ValueError(
                    f"Module '{clean_name}' declared duplicate stream trigger "
                    f"'{trigger.trigger_name}'."
                )
            seen_triggers.add(trigger.trigger_name)

        norm_mappings: dict[tuple[str, str], str] = {}
        for (raw_vendor, raw_entity), raw_canonical in self.source_entity_mappings.items():
            v_key = raw_vendor.strip().lower()
            e_key = raw_entity.strip()
            c_val = raw_canonical.strip().upper()
            if not v_key or not e_key or not c_val:
                raise ValueError(
                    f"Module '{clean_name}' has empty key/value in source_entity_mappings."
                )
            norm_mappings[(v_key, e_key)] = c_val

        object.__setattr__(self, "name", clean_name)
        object.__setattr__(self, "display_title", clean_title)
        object.__setattr__(self, "source_entity_mappings", MappingProxyType(norm_mappings))
        object.__setattr__(
            self,
            "allowed_connection_categories",
            frozenset(c.strip().upper() for c in self.allowed_connection_categories if c.strip()),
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
            "egress_connection_categories",
            frozenset(c.strip().upper() for c in self.egress_connection_categories if c.strip()),
        )
        object.__setattr__(
            self,
            "group_signal_names",
            frozenset(s.strip() for s in self.group_signal_names if s.strip()),
        )
        clean_links: dict[str, str] = {}
        for event_type, tmpl in self.notification_link_templates.items():
            clean_evt = event_type.strip()
            clean_tmpl = tmpl.strip()
            if not clean_evt or not clean_tmpl.startswith("/") or clean_tmpl.startswith("//"):
                raise ValueError(
                    f"Module '{self.name}' declared invalid notification link template "
                    f"for '{event_type}': must be a relative '/...' path."
                )
            if "://" in clean_tmpl:
                raise ValueError(
                    f"Module '{self.name}' notification link template for '{event_type}' "
                    "must not contain a URL scheme."
                )
            clean_links[clean_evt] = clean_tmpl
        object.__setattr__(self, "notification_link_templates", MappingProxyType(clean_links))

    @property
    def supported_canonical_entity_types(self) -> frozenset[str]:
        return frozenset(entity.canonical_type for entity in self.entities)


@dataclass(frozen=True)
class TenancyManifest:
    """Declarative entry-point manifest registered via ``integrena.tenancy``."""

    name: str
    api_tenancy_factory: CallableRef | None = None
    worker_tenancy_factory: CallableRef | None = None
    module_overlay_factory: CallableRef | None = None
    control_migrations_dir: Path | None = None
    tenant_rls_migrations_dir: Path | None = None

    def __post_init__(self) -> None:
        clean_name = self.name.strip().lower()
        if not clean_name or _MODULE_NAME_RE.fullmatch(clean_name) is None:
            raise ValueError(
                f"Invalid TenancyManifest.name '{self.name}': "
                "expected lowercase identifier matching ^[a-z][a-z0-9_-]{0,63}$."
            )
        object.__setattr__(self, "name", clean_name)


__all__ = [
    "ActivityRegistrationSpec",
    "CompositeFkOverlaySpec",
    "ControlMigrationsManifest",
    "EntityDefinition",
    "ModuleManifest",
    "ScopedPartialIndexOverlaySpec",
    "ScopedUniqueOverlaySpec",
    "StreamTriggerSpec",
    "TenancyManifest",
    "TenantTableOverlaySpec",
    "UseCaseSlice",
]

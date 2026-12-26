"""Zero-N+1 WorkflowPresentationResolver and tag lookup helpers."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass, replace

from connections import (
    SYNC_SCHEDULE_ID_PREFIX,
    SYNC_WORKFLOW_ID_PREFIX,
    ConnectionEntityConfig,
    ConnectionsIdPrefix,
    ConnectionSpec,
)
from http_api import WorkflowRunPresentationResolverPort, strip_tenant_workflow_prefix
from temporal import (
    WorkflowCatalogEntryDto,
    WorkflowExecutionSummary,
    WorkflowScheduleSummary,
    WorkflowTriggerKind,
)

_CAMEL_BOUNDARY_RE = re.compile(r"(?<!^)(?=[A-Z])")
_SYNC_SCHED_ID_RE = re.compile(
    rf"^{re.escape(SYNC_SCHEDULE_ID_PREFIX)}({ConnectionsIdPrefix.CONNECTION.value}_[a-zA-Z0-9_]+)-({ConnectionsIdPrefix.CONNECTION_ENTITY.value}_[a-zA-Z0-9_]+)$"
)
_SYNC_WF_ID_RE = re.compile(
    rf"^{re.escape(SYNC_WORKFLOW_ID_PREFIX)}({ConnectionsIdPrefix.CONNECTION.value}_[a-zA-Z0-9_]+):({ConnectionsIdPrefix.CONNECTION_ENTITY.value}_[a-zA-Z0-9_]+)(?:[:\-](.+))?$"
)


def _humanize_workflow_type(workflow_type: str) -> str:
    clean = workflow_type.strip()
    if "." in clean:
        clean = clean.rsplit(".", 1)[-1]
    if clean.endswith("Workflow") and len(clean) > len("Workflow"):
        clean = clean[: -len("Workflow")]
    spaced = _CAMEL_BOUNDARY_RE.sub(" ", clean).replace("_", " ").strip()
    return spaced or workflow_type


def format_entity_label(raw_name: str) -> str:
    """Format a connection source entity name for operator display."""
    clean = raw_name.strip()
    if not clean:
        return "Entity"
    if "_" in clean:
        return " ".join(part.capitalize() for part in clean.split("_") if part)
    return clean


def _trigger_label_for_kind(kind: WorkflowTriggerKind) -> str:
    match kind:
        case WorkflowTriggerKind.STREAM:
            return "Stream"
        case WorkflowTriggerKind.SCHEDULED:
            return "Scheduled"
        case WorkflowTriggerKind.MANUAL:
            return "Manual"
        case WorkflowTriggerKind.WEBHOOK:
            return "Webhook"
        case WorkflowTriggerKind.EVENT:
            return "Event"


@dataclass(frozen=True)
class ResolvedWorkflowPresentation:
    """Operator-friendly display metadata derived for one workflow run or schedule."""

    display_name: str
    tags: tuple[str, ...]
    trigger_label: str
    target_summary: str | None = None


class WorkflowPresentationResolver:
    """Zero-N+1 in-memory resolver mapping raw Temporal IDs to human-readable context."""

    def __init__(
        self,
        *,
        connections: Sequence[ConnectionSpec] = (),
        entities: Sequence[ConnectionEntityConfig] = (),
        workflow_catalog: Sequence[WorkflowCatalogEntryDto] = (),
        presentation_resolver: WorkflowRunPresentationResolverPort | None = None,
    ) -> None:
        self._connections_by_id: dict[str, ConnectionSpec] = {c.id: c for c in connections}
        self._entities_by_id: dict[str, ConnectionEntityConfig] = {e.id: e for e in entities}
        self._entities_by_schedule: dict[str, ConnectionEntityConfig] = {
            e.temporal_schedule_id: e for e in entities if e.temporal_schedule_id
        }
        self._catalog_by_type: dict[str, WorkflowCatalogEntryDto] = {
            item.workflow_type: item for item in workflow_catalog
        }
        self._presentation_resolver = presentation_resolver

    def _resolve_sync_pair(
        self, connection_id: str | None, entity_id: str | None
    ) -> tuple[str | None, str | None]:
        conn = self._connections_by_id.get(connection_id) if connection_id else None
        ent = self._entities_by_id.get(entity_id) if entity_id else None
        if conn is not None and ent is not None:
            ent_label = format_entity_label(ent.source_entity_name)
            return (
                f"{conn.name} → {ent_label}",
                f"{conn.vendor} · {format_entity_label(ent.canonical_entity_type)}",
            )
        if conn is not None:
            return (f"{conn.name} Sync", conn.vendor)
        if ent is not None:
            return (f"Connection Sync · {format_entity_label(ent.source_entity_name)}", None)
        return (None, None)

    def resolve_run(self, summary: WorkflowExecutionSummary) -> ResolvedWorkflowPresentation:
        defn = self._catalog_by_type.get(summary.workflow_type)
        base_name = (
            defn.display_name
            if defn is not None
            else _humanize_workflow_type(summary.workflow_type)
        )
        tags = defn.tags if defn is not None else ()
        trigger_label = _trigger_label_for_kind(defn.trigger_kind) if defn is not None else "Event"
        wf_id = strip_tenant_workflow_prefix(summary.workflow_id)

        sync_match = _SYNC_WF_ID_RE.match(wf_id)
        if sync_match is not None:
            conn_id, ent_id, suffix = sync_match.group(1), sync_match.group(2), sync_match.group(3)
            resolved_name, resolved_target = self._resolve_sync_pair(conn_id, ent_id)
            trigger_label = (
                "Manual"
                if suffix and suffix.startswith(f"{ConnectionsIdPrefix.SYNC_RUN.value}_")
                else "Scheduled"
            )
            return ResolvedWorkflowPresentation(
                display_name=resolved_name or base_name,
                tags=tags,
                trigger_label=trigger_label,
                target_summary=resolved_target or "Connection Entity Sync",
            )

        if self._presentation_resolver is not None:
            normalized_summary = (
                summary if wf_id == summary.workflow_id else replace(summary, workflow_id=wf_id)
            )
            plugin_pres = self._presentation_resolver.resolve_workflow_presentation(
                normalized_summary
            )
            if plugin_pres is not None:
                return ResolvedWorkflowPresentation(
                    display_name=plugin_pres.display_name or base_name,
                    tags=plugin_pres.tags if plugin_pres.tags is not None else tags,
                    trigger_label=plugin_pres.trigger_label or trigger_label,
                    target_summary=plugin_pres.target_summary,
                )

        if wf_id.startswith("cmd:"):
            parts = wf_id.split(":", 2)
            endpoint_slug = parts[1].strip() if len(parts) >= 2 and parts[1].strip() else "webhook"
            short_hash = parts[2][:10] if len(parts) == 3 and parts[2].strip() else ""
            return ResolvedWorkflowPresentation(
                display_name=base_name,
                tags=tags,
                trigger_label="Webhook",
                target_summary=(
                    f"{endpoint_slug} · Batch {short_hash}" if short_hash else endpoint_slug
                ),
            )

        if wf_id.startswith(("replay:", "wf-replay-")):
            return ResolvedWorkflowPresentation(
                display_name=base_name,
                tags=tags or ("replay",),
                trigger_label="Manual (Audited)",
                target_summary=wf_id,
            )

        return ResolvedWorkflowPresentation(
            display_name=base_name,
            tags=tags,
            trigger_label=trigger_label,
            target_summary=None,
        )

    def resolve_schedule(self, schedule: WorkflowScheduleSummary) -> ResolvedWorkflowPresentation:
        defn = self._catalog_by_type.get(schedule.workflow_type)
        base_name = (
            defn.display_name
            if defn is not None
            else _humanize_workflow_type(schedule.workflow_type)
        )
        tags = defn.tags if defn is not None else ()
        raw_sched_id = schedule.schedule_id.strip()
        sched_id = strip_tenant_workflow_prefix(raw_sched_id)

        matched_ent = self._entities_by_schedule.get(
            raw_sched_id
        ) or self._entities_by_schedule.get(sched_id)
        if matched_ent is not None:
            resolved_name, resolved_target = self._resolve_sync_pair(
                matched_ent.connection_id, matched_ent.id
            )
            return ResolvedWorkflowPresentation(
                display_name=resolved_name or base_name,
                tags=tags,
                trigger_label="Scheduled",
                target_summary=resolved_target,
            )

        sched_match = _SYNC_SCHED_ID_RE.match(sched_id)
        if sched_match is not None:
            resolved_name, resolved_target = self._resolve_sync_pair(
                sched_match.group(1), sched_match.group(2)
            )
            return ResolvedWorkflowPresentation(
                display_name=resolved_name or base_name,
                tags=tags,
                trigger_label="Scheduled",
                target_summary=resolved_target,
            )

        if sched_id.startswith("sched:"):
            parts = [p for p in sched_id.split(":")[1:] if p]
            label = " → ".join(format_entity_label(p.replace("-", "_")) for p in parts)
            return ResolvedWorkflowPresentation(
                display_name=label or base_name,
                tags=tags,
                trigger_label="Scheduled",
                target_summary=base_name,
            )

        return ResolvedWorkflowPresentation(
            display_name=base_name,
            tags=tags,
            trigger_label="Scheduled",
            target_summary=schedule.notes,
        )


def workflow_types_for_tag(
    tag: str,
    *,
    catalog: Sequence[WorkflowCatalogEntryDto] = (),
) -> tuple[str, ...]:
    """Return all registered Temporal workflow types carrying the given solution-defined tag."""
    normalized = tag.strip().lower()
    if not normalized:
        return ()
    return tuple(
        d.workflow_type for d in catalog if any(t.strip().lower() == normalized for t in d.tags)
    )

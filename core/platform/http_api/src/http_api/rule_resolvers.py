"""Generic Layer-1 rule-based extension resolvers (zero vertical code)."""

from __future__ import annotations

from collections.abc import Sequence

from delivery_ledger import DeliveryLedgerEntry
from http_api.extension_ports import (
    DeliveryWorkflowIdResolverPort,
    WorkflowRunPresentation,
    WorkflowRunPresentationResolverPort,
)
from runtime.entity_specs import (
    DeliveryWorkflowIdRule as DeliveryWorkflowIdRule,
)
from runtime.entity_specs import (
    WorkflowPrefixPresentationRule as WorkflowPrefixPresentationRule,
)
from temporal import WorkflowExecutionSummary


class RuleBasedDeliveryWorkflowIdResolver(DeliveryWorkflowIdResolverPort):
    """Generic rule-driven DeliveryWorkflowIdResolverPort configured by vertical modules."""

    def __init__(self, rules: Sequence[DeliveryWorkflowIdRule]) -> None:
        self._rules = tuple(rules)

    def derive_workflow_id(self, entry: DeliveryLedgerEntry) -> str | None:
        corr = entry.correlation_id.strip() if entry.correlation_id else ""
        if not corr:
            return None
        if entry.entity_type is None:
            return None
        for rule in self._rules:
            if entry.entity_type not in rule.entity_types:
                continue
            if (
                rule.direct_idempotency_prefixes
                and entry.idempotency_key.startswith(rule.direct_idempotency_prefixes)
            ) or corr.startswith(rule.direct_correlation_prefixes):
                return corr
            if rule.fallback_correlation_prefix is None:
                return None
            return f"{rule.fallback_correlation_prefix}{corr}"
        return None


class RuleBasedWorkflowPresentationResolver(WorkflowRunPresentationResolverPort):
    """Generic prefix-driven WorkflowRunPresentationResolverPort configured by vertical modules."""

    def __init__(self, rules: Sequence[WorkflowPrefixPresentationRule]) -> None:
        self._rules = tuple(rules)

    def resolve_workflow_presentation(
        self,
        summary: WorkflowExecutionSummary,
    ) -> WorkflowRunPresentation | None:
        wf_id = summary.workflow_id.strip()
        for rule in self._rules:
            if not wf_id.startswith(rule.prefix):
                continue
            if rule.use_full_workflow_id:
                target_summary: str | None = wf_id
            else:
                suffix = wf_id.removeprefix(rule.prefix).strip()
                if rule.max_suffix_length is not None and len(suffix) > rule.max_suffix_length:
                    suffix = suffix[: rule.max_suffix_length]
                if not suffix and rule.omit_target_if_empty:
                    target_summary = None
                elif rule.target_template is not None:
                    target_summary = rule.target_template.format(suffix=suffix)
                else:
                    target_summary = suffix or None
            return WorkflowRunPresentation(
                tags=rule.tags,
                trigger_label=rule.trigger_label,
                target_summary=target_summary,
            )
        return None


__all__ = [
    "DeliveryWorkflowIdRule",
    "RuleBasedDeliveryWorkflowIdResolver",
    "RuleBasedWorkflowPresentationResolver",
    "WorkflowPrefixPresentationRule",
]

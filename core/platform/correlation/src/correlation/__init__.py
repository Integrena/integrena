"""Generic Platform Workflow Correlation & Connected Workflow Links capability.

Root package eagerly exports ONLY workflow-sandbox-pure domain & Temporal contract types;
ORM models, SQLAlchemy adapters, and Temporal workflows/activities are lazily resolved via
PEP 562 ``__getattr__`` so Temporal workflow sandboxes stay 100% pure.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

from correlation.domain import WorkflowCorrelation
from correlation.expiry_contracts import (
    ACTIVITY_SWEEP_EXPIRED_CORRELATIONS,
    CORRELATION_EXPIRY_PASSTHROUGH_MODULES,
    WORKFLOW_CORRELATION_EXPIRY_SWEEP,
    CorrelationExpirySweepInput,
    CorrelationExpirySweepOutcome,
    ExpiredCorrelationHandlerFn,
    ExpiredCorrelationHandlerRegistry,
)
from correlation.lifecycle import (
    AsyncLinkSpec,
    Step2BindOutcome,
    bind_step2_link,
    complete_step2_link,
    dispatch_expired_links_by_workflow_type,
    format_scoped_correlation_key,
    parse_scoped_correlation_key,
    register_waiting_links,
)
from correlation.links_domain import (
    TERMINAL_WORKFLOW_LINK_STATUSES,
    WORKFLOW_LINK_ID_PREFIX,
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindOutcome,
    WorkflowLinkBindStatus,
    WorkflowLinkKind,
    WorkflowLinkStatus,
    WorkflowLinkStatusCounts,
    WorkflowRunLinkTree,
)

if TYPE_CHECKING:
    from correlation.adapters import (
        SqlAlchemyCorrelationRepository,
        correlation_to_domain,
        correlation_to_record,
    )
    from correlation.db_provider_repo import DatabaseProviderCorrelationRepository
    from correlation.expiry_activities import CorrelationExpiryActivities
    from correlation.expiry_sweeper import CorrelationExpirySweeper
    from correlation.expiry_workflow import CorrelationExpirySweepWorkflow
    from correlation.links_adapters import (
        SqlAlchemyWorkflowLinkRepository,
        workflow_link_to_domain,
        workflow_link_to_record,
    )
    from correlation.links_db_provider import DatabaseProviderWorkflowLinkRepository
    from correlation.links_models import WorkflowLinkRecord
    from correlation.links_ports import WorkflowLinkErrorCode, WorkflowLinkRepositoryPort
    from correlation.models import WorkflowCorrelationRecord
    from correlation.ports import CorrelationRepositoryPort
    from correlation.service import PlatformStreamCorrelationResolver

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "SqlAlchemyCorrelationRepository": ("correlation.adapters", "SqlAlchemyCorrelationRepository"),
    "correlation_to_domain": ("correlation.adapters", "correlation_to_domain"),
    "correlation_to_record": ("correlation.adapters", "correlation_to_record"),
    "DatabaseProviderCorrelationRepository": (
        "correlation.db_provider_repo",
        "DatabaseProviderCorrelationRepository",
    ),
    "CorrelationExpiryActivities": (
        "correlation.expiry_activities",
        "CorrelationExpiryActivities",
    ),
    "CorrelationExpirySweeper": ("correlation.expiry_sweeper", "CorrelationExpirySweeper"),
    "CorrelationExpirySweepWorkflow": (
        "correlation.expiry_workflow",
        "CorrelationExpirySweepWorkflow",
    ),
    "SqlAlchemyWorkflowLinkRepository": (
        "correlation.links_adapters",
        "SqlAlchemyWorkflowLinkRepository",
    ),
    "workflow_link_to_domain": ("correlation.links_adapters", "workflow_link_to_domain"),
    "workflow_link_to_record": ("correlation.links_adapters", "workflow_link_to_record"),
    "DatabaseProviderWorkflowLinkRepository": (
        "correlation.links_db_provider",
        "DatabaseProviderWorkflowLinkRepository",
    ),
    "WorkflowLinkRecord": ("correlation.links_models", "WorkflowLinkRecord"),
    "WorkflowLinkErrorCode": ("correlation.links_ports", "WorkflowLinkErrorCode"),
    "WorkflowLinkRepositoryPort": ("correlation.links_ports", "WorkflowLinkRepositoryPort"),
    "WorkflowCorrelationRecord": ("correlation.models", "WorkflowCorrelationRecord"),
    "CorrelationRepositoryPort": ("correlation.ports", "CorrelationRepositoryPort"),
    "PlatformStreamCorrelationResolver": (
        "correlation.service",
        "PlatformStreamCorrelationResolver",
    ),
}


def __getattr__(name: str) -> object:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod_name, attr_name = target
    value: object = getattr(importlib.import_module(mod_name), attr_name)
    globals()[name] = value
    return value


__all__ = [
    "ACTIVITY_SWEEP_EXPIRED_CORRELATIONS",
    "CORRELATION_EXPIRY_PASSTHROUGH_MODULES",
    "TERMINAL_WORKFLOW_LINK_STATUSES",
    "WORKFLOW_CORRELATION_EXPIRY_SWEEP",
    "WORKFLOW_LINK_ID_PREFIX",
    "AsyncLinkSpec",
    "CorrelationExpiryActivities",
    "CorrelationExpirySweepInput",
    "CorrelationExpirySweepOutcome",
    "CorrelationExpirySweepWorkflow",
    "CorrelationExpirySweeper",
    "CorrelationRepositoryPort",
    "DatabaseProviderCorrelationRepository",
    "DatabaseProviderWorkflowLinkRepository",
    "ExpiredCorrelationHandlerFn",
    "ExpiredCorrelationHandlerRegistry",
    "PlatformStreamCorrelationResolver",
    "SqlAlchemyCorrelationRepository",
    "SqlAlchemyWorkflowLinkRepository",
    "Step2BindOutcome",
    "WorkflowCorrelation",
    "WorkflowCorrelationRecord",
    "WorkflowLink",
    "WorkflowLinkBatchBindRequest",
    "WorkflowLinkBindOutcome",
    "WorkflowLinkBindStatus",
    "WorkflowLinkErrorCode",
    "WorkflowLinkKind",
    "WorkflowLinkRecord",
    "WorkflowLinkRepositoryPort",
    "WorkflowLinkStatus",
    "WorkflowLinkStatusCounts",
    "WorkflowRunLinkTree",
    "bind_step2_link",
    "complete_step2_link",
    "correlation_to_domain",
    "correlation_to_record",
    "dispatch_expired_links_by_workflow_type",
    "format_scoped_correlation_key",
    "parse_scoped_correlation_key",
    "register_waiting_links",
    "workflow_link_to_domain",
    "workflow_link_to_record",
]

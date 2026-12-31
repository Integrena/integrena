"""Generic Platform Workflow Correlation & Connected Workflow Links capability."""

from __future__ import annotations

from correlation.adapters import (
    SqlAlchemyCorrelationRepository,
    correlation_to_domain,
    correlation_to_record,
)
from correlation.db_provider_repo import DatabaseProviderCorrelationRepository
from correlation.domain import WorkflowCorrelation
from correlation.links_adapters import (
    SqlAlchemyWorkflowLinkRepository,
    workflow_link_to_domain,
    workflow_link_to_record,
)
from correlation.links_db_provider import DatabaseProviderWorkflowLinkRepository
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
from correlation.links_models import WorkflowLinkRecord
from correlation.links_ports import WorkflowLinkErrorCode, WorkflowLinkRepositoryPort
from correlation.models import WorkflowCorrelationRecord
from correlation.ports import CorrelationRepositoryPort
from correlation.service import PlatformStreamCorrelationResolver

__all__ = [
    "TERMINAL_WORKFLOW_LINK_STATUSES",
    "WORKFLOW_LINK_ID_PREFIX",
    "CorrelationRepositoryPort",
    "DatabaseProviderCorrelationRepository",
    "DatabaseProviderWorkflowLinkRepository",
    "PlatformStreamCorrelationResolver",
    "SqlAlchemyCorrelationRepository",
    "SqlAlchemyWorkflowLinkRepository",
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
    "correlation_to_domain",
    "correlation_to_record",
    "workflow_link_to_domain",
    "workflow_link_to_record",
]

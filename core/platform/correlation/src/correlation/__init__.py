"""Generic Platform Workflow Correlation capability (zero vertical imports)."""

from __future__ import annotations

from correlation.adapters import (
    SqlAlchemyCorrelationRepository,
    correlation_to_domain,
    correlation_to_record,
)
from correlation.db_provider_repo import DatabaseProviderCorrelationRepository
from correlation.domain import WorkflowCorrelation
from correlation.models import WorkflowCorrelationRecord
from correlation.ports import CorrelationRepositoryPort
from correlation.service import PlatformStreamCorrelationResolver

__all__ = [
    "CorrelationRepositoryPort",
    "DatabaseProviderCorrelationRepository",
    "PlatformStreamCorrelationResolver",
    "SqlAlchemyCorrelationRepository",
    "WorkflowCorrelation",
    "WorkflowCorrelationRecord",
    "correlation_to_domain",
    "correlation_to_record",
]

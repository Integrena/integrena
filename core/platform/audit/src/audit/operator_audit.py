"""Fail-closed NERC CIP operator audit trail append helper."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime

import structlog

from audit.domain import OperatorAuditEntry, PlatformAuditAction
from audit.ports import OperatorAuditActorPort, OperatorAuditLogAppenderPort
from seedwork import DomainError, Result, TransientError

logger = structlog.get_logger(__name__)


async def append_operator_audit(
    ops_store: OperatorAuditLogAppenderPort | None,
    *,
    operator: OperatorAuditActorPort,
    action: PlatformAuditAction | str,
    resource_type: str,
    resource_id: str,
    reason: str,
    now: datetime,
    metadata: Mapping[str, str] | None = None,
    failure_event: str = "operator_audit_append_failed",
    unavailable_message: str = "Audit log store is unavailable; refusing unaudited operation.",
) -> Result[None, DomainError]:
    """Append an immutable NERC CIP operator audit entry, failing closed on any persistence error."""
    if ops_store is None:
        return Result.fail(
            TransientError(
                code="AUDIT_STORE_UNAVAILABLE",
                message=unavailable_message,
                remediation_hint=(
                    "Wire an OperatorAuditLogAppenderPort before executing audited actions."
                ),
            )
        )
    action_value = action.value if isinstance(action, PlatformAuditAction) else action
    entry = OperatorAuditEntry.create(
        actor_subject=operator.subject,
        action=action_value,
        resource_type=resource_type,
        resource_id=resource_id,
        reason=reason,
        metadata={**operator.audit_context_metadata(), **(metadata or {})},
        created_at_utc=now,
    )
    audit_res = await ops_store.append_audit_log(entry)
    if audit_res.is_err:
        audit_err = audit_res.unwrap_err()
        logger.error(
            failure_event,
            action=action_value,
            resource_type=resource_type,
            resource_id=resource_id,
            error_code=audit_err.code,
        )
        return Result.fail(audit_err)
    return Result.ok(None)


__all__ = ["append_operator_audit"]

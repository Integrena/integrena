"""Helper registering durable async-callback workflow links for live HES profile dispatches."""

from __future__ import annotations

from datetime import datetime

from connections import ConnectionSpec
from correlation import WorkflowLink, WorkflowLinkErrorCode, WorkflowLinkKind, WorkflowLinkStatus
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    ProfileReadBatch,
    ProfileReadCommand,
    ProfileReadRepositoryPort,
)
from energy.use_cases.profile_read._publisher import CommandExecutionOutcome
from energy.use_cases.profile_read.contracts import (
    resolve_profile_read_response_workflow_name,
    resolve_profile_read_workflow_name,
)
from runtime.worker import RuntimeContext
from seedwork import DomainError, Result, TransientError


async def record_awaiting_profile_command(
    *,
    ctx: RuntimeContext,
    profile_repo: ProfileReadRepositoryPort,
    batch: ProfileReadBatch,
    command: ProfileReadCommand,
    attempts_used: int,
    vendor: str,
    hes_conn: ConnectionSpec,
    hes_job_id: str,
    bronze_uri: str | None,
    now_utc: datetime,
) -> Result[CommandExecutionOutcome, DomainError]:
    """Register WAITING platform link first (idempotent), then persist AWAITING_HES_DATA."""
    if ctx.workflow_link_repo is None:
        return Result.fail(
            TransientError(
                code=WorkflowLinkErrorCode.UNAVAILABLE.value,
                message="workflow_link_repo is required to register async HES callback links.",
                remediation_hint="Verify workflow_link_repo is wired on worker RuntimeContext.",
            )
        )

    parent_type = resolve_profile_read_workflow_name(batch.profile_name, batch.command_to)
    child_type = resolve_profile_read_response_workflow_name(batch.profile_name, batch.command_to)
    link = WorkflowLink.create(
        module_name=ENERGY_MODULE_NAME,
        root_workflow_id=batch.temporal_workflow_id,
        parent_workflow_id=batch.temporal_workflow_id,
        parent_workflow_type=parent_type,
        child_workflow_type=child_type,
        link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
        status=WorkflowLinkStatus.WAITING,
        correlation_key=f"{vendor}:{hes_job_id}",
        secondary_key=command.tracking_id,
        item_label=command.device_id,
        waiting_on_label=hes_conn.name,
        root_trace_id=batch.trace_id,
        connection_id=hes_conn.id,
        vendor=vendor,
        expires_at_utc=batch.expiry_at_utc,
        clock=lambda: now_utc,
    )
    reg_res = await ctx.workflow_link_repo.register_links((link,))
    if reg_res.is_err:
        return Result.fail(reg_res.unwrap_err())

    mark_res = await profile_repo.mark_command_awaiting_hes_data(
        command_id=command.id,
        attempts_used=attempts_used,
        hes_vendor=vendor,
        hes_connection_id=hes_conn.id,
        hes_job_id=hes_job_id,
        bronze_uri=bronze_uri,
        now_utc=now_utc,
    )
    if mark_res.is_err:
        return Result.fail(mark_res.unwrap_err())

    return Result.ok(
        CommandExecutionOutcome(
            is_terminal=False,
            is_retry_scheduled=False,
            is_awaiting_callback=True,
        )
    )


__all__ = ["record_awaiting_profile_command"]

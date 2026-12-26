"""Co-located CQRS use cases for Remote Device Command Batches."""

from __future__ import annotations

from dataclasses import dataclass

from audit import OperatorAuditEntry
from energy.data.read_models import EnergyOpsStorePort
from energy.domain.models import (
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
    EnergyAuditAction,
)
from http_api import (
    AuthenticatedOperator,
    IngressTemporalDispatcherPort,
    OpsPage,
    PlatformOpsStorePort,
    validate_operator_reason,
)
from seedwork import ConflictError, DomainError, NotFoundError, Result, TransientError


@dataclass(frozen=True)
class ListDeviceCommandBatchesQuery:
    status: str | None = None
    limit: int = 50
    offset: int = 0


@dataclass(frozen=True)
class CancelDisconnectBatchCommand:
    batch_id: str
    reason: str


@dataclass(frozen=True)
class CancelDisconnectBatchResultDTO:
    batch_id: str
    workflow_id: str
    signal_delivered: bool


class ListDeviceCommandBatchesUseCase:
    """List remote device command batches for operational monitoring."""

    def __init__(self, *, ops_store: EnergyOpsStorePort) -> None:
        self._ops = ops_store

    async def execute(
        self, query: ListDeviceCommandBatchesQuery
    ) -> Result[OpsPage[DeviceCommandBatch], DomainError]:
        page = await self._ops.list_device_command_batches(
            status=query.status,
            limit=query.limit,
            offset=query.offset,
        )
        return Result.ok(page)


class CancelDisconnectBatchUseCase:
    """Signal an in-flight RemoteDisconnectBatchWorkflow to cancel pending/async commands."""

    def __init__(
        self,
        *,
        command_repo: DeviceCommandRepositoryPort,
        ingress_dispatcher: IngressTemporalDispatcherPort | None,
        platform_ops_store: PlatformOpsStorePort,
    ) -> None:
        self._command_repo = command_repo
        self._dispatcher = ingress_dispatcher
        self._platform_ops = platform_ops_store

    async def execute(
        self,
        command: CancelDisconnectBatchCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[CancelDisconnectBatchResultDTO, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        clean_reason = reason_res.unwrap()

        batch = await self._command_repo.get_batch_by_id(command.batch_id)
        if batch is None:
            return Result.fail(
                NotFoundError(
                    code="COMMAND_BATCH_NOT_FOUND",
                    message=f"DeviceCommandBatch '{command.batch_id}' was not found.",
                    remediation_hint="Verify batch_id from GET /api/v1/energy/command-batches.",
                )
            )
        if batch.is_terminal:
            return Result.fail(
                ConflictError(
                    code="COMMAND_BATCH_ALREADY_TERMINAL",
                    message=(
                        f"DeviceCommandBatch '{batch.id}' is already terminal "
                        f"({batch.status.value}) and cannot be cancelled."
                    ),
                    remediation_hint="Only active batches may be cancelled.",
                )
            )
        workflow_id = (batch.temporal_workflow_id or "").strip()
        if not workflow_id:
            return Result.fail(
                ConflictError(
                    code="COMMAND_BATCH_MISSING_WORKFLOW",
                    message=f"DeviceCommandBatch '{batch.id}' has no linked Temporal workflow ID.",
                    remediation_hint="Inspect batch lineage before retrying cancellation.",
                )
            )
        if self._dispatcher is None:
            return Result.fail(
                TransientError(
                    code="TEMPORAL_DISPATCHER_UNAVAILABLE",
                    message="Temporal workflow dispatcher is not available on this API instance.",
                    remediation_hint="Verify Temporal connectivity before cancelling batches.",
                )
            )

        audit_res = await self._platform_ops.append_audit_log(
            OperatorAuditEntry.create(
                actor_subject=operator.subject,
                action=EnergyAuditAction.DISCONNECT_BATCH_CANCEL.value,
                resource_type="device_command_batch",
                resource_id=batch.id,
                reason=clean_reason,
                metadata={
                    **operator.audit_context_metadata(),
                    "workflow_id": workflow_id,
                },
            )
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        sig_res = await self._dispatcher.signal_command_workflow(
            workflow_id=workflow_id,
            signal_name="cancel_batch",
            payload={
                "reason": clean_reason,
                "requested_by": operator.subject,
            },
        )
        if sig_res.is_err:
            return Result.fail(sig_res.unwrap_err())
        delivered = sig_res.unwrap()
        if not delivered:
            return Result.fail(
                ConflictError(
                    code="COMMAND_BATCH_WORKFLOW_NOT_RUNNING",
                    message=(
                        f"Temporal workflow '{workflow_id}' for batch '{batch.id}' is no longer "
                        "running; cancel signal was not delivered."
                    ),
                    remediation_hint="Refresh batch status to inspect its terminal outcome.",
                )
            )
        return Result.ok(
            CancelDisconnectBatchResultDTO(
                batch_id=batch.id,
                workflow_id=workflow_id,
                signal_delivered=True,
            )
        )

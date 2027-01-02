"""API-safe Remote Device Command Batch list & operator cancellation handlers (zero FastAPI)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, cast

from audit import OperatorAuditEntry, validate_operator_reason
from energy.data.api_state import EnergyApiState
from energy.domain.catalog import (
    REMOTE_DISCONNECT_SIGNAL_CANCEL_BATCH,
    EnergyWorkflowType,
)
from energy.domain.models import (
    DeviceCommandBatch,
    DeviceCommandRepositoryPort,
    EnergyAuditAction,
)
from runtime import (
    ApiEndpointRequest,
    ApiEndpointResponse,
    ApiEndpointResult,
    parse_body_str,
    parse_query_int,
    parse_query_str,
)
from runtime.read_model_contracts import IngressTemporalDispatcherPort
from seedwork import (
    AuthenticationError,
    ConflictError,
    DomainError,
    JsonDict,
    NotFoundError,
    OpsPage,
    Result,
    TransientError,
)


class _OperatorPort(Protocol):
    @property
    def subject(self) -> str: ...

    def audit_context_metadata(self) -> dict[str, str]: ...


class _AuditLogStorePort(Protocol):
    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]: ...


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

    def __init__(self, *, command_repo: DeviceCommandRepositoryPort) -> None:
        self._command_repo = command_repo

    async def execute(
        self, query: ListDeviceCommandBatchesQuery
    ) -> Result[OpsPage[DeviceCommandBatch], DomainError]:
        page = await self._command_repo.list_command_batches(
            status=query.status, limit=query.limit, offset=query.offset
        )
        return Result.ok(page)


class CancelDisconnectBatchUseCase:
    """Cancel an active disconnect batch either via Step-1 signal or Worker post-dispatch cancel."""

    def __init__(
        self,
        *,
        command_repo: DeviceCommandRepositoryPort,
        ingress_dispatcher: IngressTemporalDispatcherPort | None,
        platform_ops_store: _AuditLogStorePort,
    ) -> None:
        self._command_repo = command_repo
        self._dispatcher = ingress_dispatcher
        self._platform_ops = platform_ops_store

    async def execute(
        self,
        command: CancelDisconnectBatchCommand,
        *,
        operator: _OperatorPort,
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
            signal_name=REMOTE_DISCONNECT_SIGNAL_CANCEL_BATCH,
            payload={"reason": clean_reason, "requested_by": operator.subject},
        )
        if sig_res.is_err:
            return Result.fail(sig_res.unwrap_err())
        if sig_res.unwrap():
            return Result.ok(
                CancelDisconnectBatchResultDTO(
                    batch_id=batch.id, workflow_id=workflow_id, signal_delivered=True
                )
            )

        # Step 1 already completed sending to HES while commands await async replies;
        # dispatch Worker-side cancellation (best-effort HES cancel + WorkflowLink cancel + MDM result).
        cancel_wf_id = f"cmd-cancel:{batch.id}"
        start_res = await self._dispatcher.start_command_workflow(
            workflow_type=EnergyWorkflowType.REMOTE_DISCONNECT.value,
            workflow_id=cancel_wf_id,
            payload={
                "raw_event_id": "",
                "cancel_batch_id": batch.id,
                "policy_key": batch.policy_key,
                "correlation_id": batch.trace_id or batch.external_batch_id,
                "cancel_requested": True,
                "cancel_reason": clean_reason,
            },
        )
        if start_res.is_err:
            return Result.fail(start_res.unwrap_err())
        return Result.ok(
            CancelDisconnectBatchResultDTO(
                batch_id=batch.id, workflow_id=cancel_wf_id, signal_delivered=True
            )
        )


def _batch_to_dict(batch: DeviceCommandBatch) -> JsonDict:
    return {
        "id": batch.id,
        "external_batch_id": batch.external_batch_id,
        "source_system": batch.source_system,
        "source_transport": batch.source_transport.value,
        "command_type": batch.command_type.value,
        "response_mode": batch.response_mode.value,
        "callback_transport": batch.callback_transport.value,
        "callback_target": batch.callback_target,
        "policy_key": batch.policy_key,
        "status": batch.status.value,
        "temporal_workflow_id": batch.temporal_workflow_id,
        "raw_event_id": batch.raw_event_id,
        "expires_at_utc": batch.expires_at_utc.isoformat(),
        "total_count": batch.total_count,
        "succeeded_count": batch.succeeded_count,
        "failed_count": batch.failed_count,
        "skipped_count": batch.skipped_count,
        "blocked_count": batch.blocked_count,
        "expired_count": batch.expired_count,
        "cancelled_count": batch.cancelled_count,
        "created_at_utc": batch.created_at_utc.isoformat(),
        "completed_at_utc": batch.completed_at_utc.isoformat() if batch.completed_at_utc else None,
    }


async def list_device_command_batches(req: ApiEndpointRequest) -> ApiEndpointResult:
    if (
        not isinstance(req.module_state, EnergyApiState)
        or req.module_state.device_command_repo is None
    ):
        return Result.fail(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Device command repository is not configured.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    status_res = parse_query_str(req.query_params, "status", max_length=64)
    if status_res.is_err:
        return Result.fail(status_res.unwrap_err())
    limit_res = parse_query_int(req.query_params, "limit", default=50, ge=1, le=200)
    if limit_res.is_err:
        return Result.fail(limit_res.unwrap_err())
    offset_res = parse_query_int(req.query_params, "offset", default=0, ge=0)
    if offset_res.is_err:
        return Result.fail(offset_res.unwrap_err())
    res = await ListDeviceCommandBatchesUseCase(
        command_repo=req.module_state.device_command_repo
    ).execute(
        ListDeviceCommandBatchesQuery(
            status=status_res.unwrap(), limit=limit_res.unwrap(), offset=offset_res.unwrap()
        )
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    page = res.unwrap()
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={
                "items": [_batch_to_dict(b) for b in page.items],
                "total_count": page.total_count,
                "limit": limit_res.unwrap(),
                "offset": offset_res.unwrap(),
            },
        )
    )


async def cancel_device_command_batch(req: ApiEndpointRequest) -> ApiEndpointResult:
    if (
        not isinstance(req.module_state, EnergyApiState)
        or req.module_state.device_command_repo is None
    ):
        return Result.fail(
            TransientError(
                code="OPS_STORE_UNAVAILABLE",
                message="Device command repository is not configured.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    if req.platform_ops_store is None:
        return Result.fail(
            TransientError(
                code="AUDIT_STORE_UNAVAILABLE",
                message="Platform audit store is not configured.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    if req.operator is None:
        return Result.fail(
            AuthenticationError(
                code="AUTHENTICATION_REQUIRED",
                message="Authenticated operator identity is required to cancel a command batch.",
                remediation_hint="Authenticate with a valid operator token before retrying.",
            )
        )
    reason_res = parse_body_str(req.body_json, "reason", min_length=1, max_length=500)
    if reason_res.is_err:
        return Result.fail(reason_res.unwrap_err())
    res = await CancelDisconnectBatchUseCase(
        command_repo=req.module_state.device_command_repo,
        ingress_dispatcher=req.module_state.ingress_dispatcher,
        platform_ops_store=cast(_AuditLogStorePort, req.platform_ops_store),
    ).execute(
        CancelDisconnectBatchCommand(
            batch_id=req.path_params.get("batch_id", ""),
            reason=reason_res.unwrap() or "",
        ),
        operator=cast(_OperatorPort, req.operator),
    )
    if res.is_err:
        return Result.fail(res.unwrap_err())
    outcome = res.unwrap()
    return Result.ok(
        ApiEndpointResponse(
            status_code=200,
            body={
                "batch_id": outcome.batch_id,
                "workflow_id": outcome.workflow_id,
                "signal_delivered": outcome.signal_delivered,
            },
        )
    )


__all__ = [
    "CancelDisconnectBatchCommand",
    "CancelDisconnectBatchResultDTO",
    "CancelDisconnectBatchUseCase",
    "ListDeviceCommandBatchesQuery",
    "ListDeviceCommandBatchesUseCase",
    "cancel_device_command_batch",
    "list_device_command_batches",
]

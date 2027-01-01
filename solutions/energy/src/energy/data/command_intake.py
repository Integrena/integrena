"""API-safe Profile Read bulk command intake backed by Root-1 ingress.command_ingress."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from audit import RawEventAuditRepositoryPort
from energy.data.read_models.api_state import EnergyApiState
from energy.domain.catalog import resolve_profile_read_workflow_name
from energy.domain.models import (
    DEFAULT_PROFILE_READ_POLICY_KEY,
    DEFAULT_PROFILE_READ_TIMEZONE,
    PROFILE_READ_WORKFLOW_ID_PREFIX,
    EnergyIdPrefix,
    ProfileReadBatch,
    ProfileReadBatchStatus,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadPolicyConfig,
    ProfileReadRepositoryPort,
    ProfileReadValidationErrorCode,
)
from energy.domain.policies.profile_read import resolve_profile_read_policy
from energy.domain.rules import (
    format_local_wire_timestamp,
    validate_and_normalize_bulk_profile_request,
)
from ingress import (
    CommandWorkflowDispatcherPort,
    PersistedCommandReceipt,
    execute_audited_command_intake,
)
from runtime import (
    ApiEndpointRequest,
    ApiEndpointResponse,
    ApiEndpointResult,
    http_status_for_error_category,
)
from security import scrub_string_value
from seedwork import (
    TRACE_ID_PREFIX,
    DomainError,
    JsonDict,
    Result,
    TransientError,
    generate_id,
    utc_now,
)
from storage.ports import ObjectStoragePort

MDM_ACCEPTED_MESSAGE = "Your command has been successfully submitted and is being processed."


@dataclass(frozen=True)
class SubmitBulkProfileReadAckDto:
    """Synchronous 202 Accepted acknowledgement returned to the MDMS/SOA caller."""

    batch: ProfileReadBatch
    is_replay: bool
    ack_timestamp_local: str


class SubmitBulkProfileReadUseCase:
    """Validate, durably persist, and crash-safely start a bulk HES Profile Read workflow."""

    def __init__(
        self,
        *,
        repo: ProfileReadRepositoryPort,
        ingress_dispatcher: CommandWorkflowDispatcherPort | None,
        raw_event_repo: RawEventAuditRepositoryPort | None = None,
        object_storage: ObjectStoragePort | None = None,
        policy: ProfileReadPolicyConfig | None = None,
        policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = repo
        self._dispatcher = ingress_dispatcher
        self._raw_event_repo = raw_event_repo
        self._object_storage = object_storage
        self._policy = policy or ProfileReadPolicyConfig()
        self._policy_key = policy_key
        self._clock = clock

    async def execute(self, raw_body: JsonDict) -> Result[SubmitBulkProfileReadAckDto, DomainError]:
        norm_res = validate_and_normalize_bulk_profile_request(raw_body, policy=self._policy)
        if norm_res.is_err:
            return Result.fail(norm_res.unwrap_err())
        req = norm_res.unwrap()

        now = self._clock()
        batch_id = generate_id(EnergyIdPrefix.PROFILE_READ_BATCH)
        workflow_id = f"{PROFILE_READ_WORKFLOW_ID_PREFIX}{batch_id}"
        trace_id = generate_id(TRACE_ID_PREFIX)
        ack_ts_initial = format_local_wire_timestamp(now, iana_timezone=self._policy.iana_timezone)
        response_preview: JsonDict = {
            "requestId": req.request_id,
            "result": True,
            "data": [
                {
                    "profileName": [req.catalog_entry.profile_name.value],
                    "commandTriggered": "Bulk",
                }
            ],
            "message": MDM_ACCEPTED_MESSAGE,
            "timestamp": ack_ts_initial,
        }

        async def _persist(
            raw_event_id: str | None,
        ) -> Result[PersistedCommandReceipt[ProfileReadBatch], DomainError]:
            batch = ProfileReadBatch(
                id=batch_id,
                source_system=req.source_system,
                request_id=req.request_id,
                request_fingerprint_sha256=req.fingerprint_sha256,
                key_reference=req.key_reference,
                profile_name=req.catalog_entry.profile_name,
                profile_obis=req.catalog_entry.profile_obis_dotted,
                command_to=req.catalog_entry.destination,
                priority=req.priority,
                start_date_utc=req.start_date_utc,
                end_date_utc=req.end_date_utc,
                expiry_at_utc=req.expiry_at_utc,
                retry_count_limit=req.retry_count_limit,
                retry_interval_seconds=req.retry_interval_seconds,
                total_devices=len(req.devices),
                succeeded_count=0,
                partial_count=0,
                no_data_count=0,
                failed_count=0,
                expired_count=0,
                status=ProfileReadBatchStatus.RECEIVED,
                temporal_workflow_id=workflow_id,
                raw_event_id=raw_event_id,
                ack_timestamp_utc=now,
                created_at_utc=now,
                completed_at_utc=None,
                trace_id=trace_id,
            )
            commands = tuple(
                ProfileReadCommand(
                    id=generate_id(EnergyIdPrefix.PROFILE_READ_COMMAND),
                    batch_id=batch_id,
                    device_id=target.device_id,
                    tracking_id=target.tracking_id,
                    status=ProfileReadCommandStatus.PENDING,
                    attempts_used=0,
                    next_attempt_at_utc=now,
                    dispatch_lease_expires_at_utc=None,
                    hes_vendor=None,
                    hes_connection_id=None,
                    bronze_uri=None,
                    delivery_ledger_id=None,
                    status_delivery_ledger_id=None,
                    records_published=0,
                    error_code=None,
                    error_message=None,
                    execution_started_at_utc=None,
                    completed_at_utc=None,
                    updated_at_utc=now,
                )
                for target in req.devices
            )
            create_res = await self._repo.create_batch_idempotent(batch=batch, commands=commands)
            if create_res.is_err:
                return Result.fail(create_res.unwrap_err())
            receipt = create_res.unwrap()
            persisted = receipt.batch
            return Result.ok(
                PersistedCommandReceipt(
                    batch=persisted,
                    is_replay=receipt.is_replay,
                    needs_workflow_dispatch=(not receipt.is_replay)
                    or (persisted.status is ProfileReadBatchStatus.RECEIVED),
                    workflow_type=resolve_profile_read_workflow_name(
                        persisted.profile_name, persisted.command_to
                    ),
                    workflow_id=persisted.temporal_workflow_id,
                    workflow_payload={"batch_id": persisted.id, "policy_key": self._policy_key},
                )
            )

        intake_res = await execute_audited_command_intake(
            raw_event_repo=self._raw_event_repo,
            object_storage=self._object_storage,
            dispatcher=self._dispatcher,
            stream_name="profile_read_ingress",
            batch_id=batch_id,
            source_system=req.source_system,
            event_type=(
                f"cmd.profile_read.{req.catalog_entry.profile_name.value.lower()}"
                f".{req.catalog_entry.destination.value.lower()}"
            ),
            trace_id=trace_id,
            correlation_id=req.request_id,
            raw_body=raw_body,
            response_preview=response_preview,
            now_utc=now,
            persist_fn=_persist,
            unavailable_error_code=ProfileReadValidationErrorCode.TEMPORAL_UNAVAILABLE.value,
        )
        if intake_res.is_err:
            return Result.fail(intake_res.unwrap_err())
        persisted_receipt = intake_res.unwrap()
        ack_ts = format_local_wire_timestamp(
            persisted_receipt.batch.ack_timestamp_utc, iana_timezone=self._policy.iana_timezone
        )
        return Result.ok(
            SubmitBulkProfileReadAckDto(
                batch=persisted_receipt.batch,
                is_replay=persisted_receipt.is_replay,
                ack_timestamp_local=ack_ts,
            )
        )


def _mdms_error_response(
    err: DomainError,
    *,
    request_id: str,
    iana_timezone: str = DEFAULT_PROFILE_READ_TIMEZONE,
    clock: Callable[[], datetime] = utc_now,
) -> ApiEndpointResponse:
    status_code = http_status_for_error_category(err.category, validation_status=400)
    message = (
        "Request validation failed." if status_code == 400 else "Request could not be accepted."
    )
    payload: JsonDict = {
        "requestId": request_id,
        "result": False,
        "data": [],
        "message": message,
        "error": {
            "code": err.code,
            "description": scrub_string_value(err.message),
        },
        "timestamp": format_local_wire_timestamp(clock(), iana_timezone=iana_timezone),
    }
    return ApiEndpointResponse(status_code=status_code, body=payload)


async def submit_bulk_profile_read(req: ApiEndpointRequest) -> ApiEndpointResult:
    """MDMS bulk profile read async ingress returning MDMS 202/400/409/413/503 envelope."""
    if not isinstance(req.module_state, EnergyApiState):
        return Result.fail(
            TransientError(
                code="ENERGY_STATE_UNAVAILABLE",
                message="Energy module state is not configured on this API instance.",
                remediation_hint="Verify Energy module initialization on API startup.",
            )
        )
    state = req.module_state
    if state.profile_read_repo is None:
        return Result.fail(
            TransientError(
                code=ProfileReadValidationErrorCode.PROFILE_READ_REPO_UNAVAILABLE.value,
                message="Profile read repository is not configured on this API instance.",
                remediation_hint="Verify PostgreSQL initialization on API startup.",
            )
        )
    policy = await resolve_profile_read_policy(
        state.policy_repo, policy_key=DEFAULT_PROFILE_READ_POLICY_KEY
    )
    if req.raw_body_error is not None:
        return Result.ok(
            _mdms_error_response(
                req.raw_body_error, request_id="", iana_timezone=policy.iana_timezone
            )
        )
    raw_body = req.body_json or {}
    raw_req_id = raw_body.get("requestId")
    echo_req_id = raw_req_id.strip() if isinstance(raw_req_id, str) else ""

    uc_res = await SubmitBulkProfileReadUseCase(
        repo=state.profile_read_repo,
        ingress_dispatcher=state.ingress_dispatcher,
        raw_event_repo=state.raw_event_repo,
        object_storage=state.object_storage,
        policy=policy,
    ).execute(raw_body)
    if uc_res.is_err:
        return Result.ok(
            _mdms_error_response(
                uc_res.unwrap_err(), request_id=echo_req_id, iana_timezone=policy.iana_timezone
            )
        )
    ack = uc_res.unwrap()
    response_body: JsonDict = {
        "requestId": ack.batch.request_id,
        "result": True,
        "data": [
            {
                "profileName": [ack.batch.profile_name.value],
                "commandTriggered": "Bulk",
            }
        ],
        "message": MDM_ACCEPTED_MESSAGE,
        "timestamp": ack.ack_timestamp_local,
    }
    return Result.ok(ApiEndpointResponse(status_code=202, body=response_body))


__all__ = [
    "MDM_ACCEPTED_MESSAGE",
    "SubmitBulkProfileReadAckDto",
    "SubmitBulkProfileReadUseCase",
    "submit_bulk_profile_read",
]

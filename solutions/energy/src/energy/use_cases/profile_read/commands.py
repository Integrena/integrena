"""Co-located CQRS submission & query use cases for HES On-Demand Profile Reads."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from audit import (
    INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES,
    RawEventAudit,
    RawEventAuditRepositoryPort,
    RawEventStatus,
)
from energy.domain.models import (
    DEFAULT_PROFILE_READ_POLICY_KEY,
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
from energy.domain.rules import (
    format_local_wire_timestamp,
    validate_and_normalize_bulk_profile_request,
)
from energy.use_cases.profile_read.contracts import resolve_profile_read_workflow_name
from http_api import IngressTemporalDispatcherPort, OpsPage
from seedwork import (
    TRACE_ID_PREFIX,
    DomainError,
    JsonDict,
    NotFoundError,
    Result,
    TransientError,
    generate_id,
    utc_now,
)
from storage.ports import ObjectStoragePort, StorageLayer

_MDM_ACCEPTED_MESSAGE = "Your command has been successfully submitted and is being processed."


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
        ingress_dispatcher: IngressTemporalDispatcherPort | None,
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
            "message": _MDM_ACCEPTED_MESSAGE,
            "timestamp": ack_ts_initial,
        }
        raw_event_id: str | None = None
        if self._raw_event_repo is not None:
            raw_bytes = json.dumps(raw_body, sort_keys=True, separators=(",", ":")).encode("utf-8")
            inline_req: JsonDict | None = raw_body
            bronze_uri: str | None = None
            if len(raw_bytes) > INLINE_TRANSACTIONAL_PAYLOAD_MAX_BYTES:
                inline_req = None
                if self._object_storage is not None:
                    spill_res = await self._object_storage.put_partitioned(
                        layer=StorageLayer.BRONZE,
                        stream_name="profile_read_ingress",
                        batch_id=batch_id,
                        data=raw_bytes,
                        extension="json",
                        content_type="application/json",
                        partition_date_utc=now,
                    )
                    if spill_res.is_ok:
                        bronze_uri = spill_res.unwrap()
            ev_res = RawEventAudit.received(
                source_system=req.source_system,
                event_type=(
                    f"cmd.profile_read.{req.catalog_entry.profile_name.value.lower()}"
                    f".{req.catalog_entry.destination.value.lower()}"
                ),
                payload_sha256=hashlib.sha256(raw_bytes).hexdigest(),
                payload_bytes=len(raw_bytes),
                received_at_utc=now,
                trace_id=trace_id,
                correlation_id=req.request_id,
                http_status_code=202,
                request_payload_json=inline_req,
                response_payload_json=response_preview,
                bronze_uri=bronze_uri,
                status=RawEventStatus.NORMALIZED,
                processed_at_utc=now,
            )
            if ev_res.is_ok:
                save_res = await self._raw_event_repo.save(ev_res.unwrap())
                if save_res.is_ok:
                    raw_event_id = save_res.unwrap().id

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

        # Store-before-forward: commit durably BEFORE starting Temporal or returning 202
        create_res = await self._repo.create_batch_idempotent(batch=batch, commands=commands)
        if create_res.is_err:
            return Result.fail(create_res.unwrap_err())
        receipt = create_res.unwrap()
        persisted = receipt.batch

        # Crash-safe dispatch: start Temporal on new batch OR replay still stuck in RECEIVED
        needs_dispatch = (not receipt.is_replay) or (
            persisted.status is ProfileReadBatchStatus.RECEIVED
        )
        if needs_dispatch:
            if self._dispatcher is None:
                return Result.fail(
                    TransientError(
                        code=ProfileReadValidationErrorCode.TEMPORAL_UNAVAILABLE.value,
                        message="Temporal workflow dispatcher is not configured on this API instance.",
                        remediation_hint=(
                            "Verify Temporal connectivity and replay the identical requestId once recovered."
                        ),
                    )
                )
            start_res = await self._dispatcher.start_command_workflow(
                workflow_type=resolve_profile_read_workflow_name(
                    persisted.profile_name, persisted.command_to
                ),
                workflow_id=persisted.temporal_workflow_id,
                payload={
                    "batch_id": persisted.id,
                    "policy_key": self._policy_key,
                },
            )
            if start_res.is_err:
                return Result.fail(start_res.unwrap_err())

        ack_ts = format_local_wire_timestamp(
            persisted.ack_timestamp_utc, iana_timezone=self._policy.iana_timezone
        )
        return Result.ok(
            SubmitBulkProfileReadAckDto(
                batch=persisted,
                is_replay=receipt.is_replay,
                ack_timestamp_local=ack_ts,
            )
        )


class GetProfileReadBatchUseCase:
    """Fetch a single profile read batch summary by ID."""

    def __init__(self, *, repo: ProfileReadRepositoryPort) -> None:
        self._repo = repo

    async def execute(self, batch_id: str) -> Result[ProfileReadBatch, DomainError]:
        clean = batch_id.strip()
        found = await self._repo.get_batch_by_id(clean)
        if found is None:
            return Result.fail(
                NotFoundError(
                    code=ProfileReadValidationErrorCode.PROFILE_READ_BATCH_NOT_FOUND.value,
                    message=f"Profile read batch '{clean}' was not found.",
                    remediation_hint="Verify batch_id from GET /api/v1/profile-reads.",
                )
            )
        return Result.ok(found)


class ListProfileReadBatchesUseCase:
    """List profile read batches with optional status filter and pagination."""

    def __init__(self, *, repo: ProfileReadRepositoryPort) -> None:
        self._repo = repo

    async def execute(
        self,
        *,
        status: ProfileReadBatchStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> Result[OpsPage[ProfileReadBatch], DomainError]:
        return Result.ok(await self._repo.list_batches(status=status, limit=limit, offset=offset))


__all__ = [
    "GetProfileReadBatchUseCase",
    "ListProfileReadBatchesUseCase",
    "SubmitBulkProfileReadAckDto",
    "SubmitBulkProfileReadUseCase",
]

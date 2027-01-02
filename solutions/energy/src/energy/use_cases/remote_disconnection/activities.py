"""Remote Disconnection Temporal activities, Root-1 InboundBindingConfig, & Expiry Sweeper."""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import NoReturn
from zoneinfo import ZoneInfo

import structlog
from temporalio import activity
from temporalio.exceptions import ApplicationError

from audit import RawEventAudit, RawEventAuditRepositoryPort, RawEventStatus
from calendars import CalendarRepositoryPort
from calendars.domain import BLACKOUT_CALENDAR_KINDS
from connections import ConnectionProtocol
from connectors.runtime.command_contracts import (
    CommandRouterPort,
    WireCommandCancelRequest,
    WireCommandDispatchRequest,
)
from connectors.runtime.rest_query import BatchKeyLookupClientPort
from connectors.runtime.result_delivery import (
    ResultDeliveryRequest,
    ResultDeliveryTransportPort,
    ResultPayloadPart,
)
from correlation import (
    CorrelationRepositoryPort,
    WorkflowCorrelation,
    WorkflowLink,
    WorkflowLinkRepositoryPort,
    WorkflowLinkStatus,
)
from delivery_ledger import DeliveryReceipt, DeliveryStatus
from energy.domain.catalog import ENERGY_MDM_RESULT_TOPIC
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    CommandResponseMode,
    Consumer,
    ConsumerRepositoryPort,
    DeviceCommand,
    DeviceCommandBatch,
    DeviceCommandBatchStatus,
    DeviceCommandRepositoryPort,
    DeviceCommandStatus,
    DeviceCommandType,
    DisconnectPolicy,
    DisconnectPolicyRepositoryPort,
    DisconnectReasonCode,
    EnergyConnectionCategory,
    EnergyEntity,
    HesDispatchMode,
    MeterAsset,
    MeterAssetRepositoryPort,
    MeterEventCategory,
    MeterEventRepositoryPort,
    MeterHesBindingRepositoryPort,
    ServicePointRepositoryPort,
)
from energy.domain.rules import (
    MeterBillingStatusSnapshot,
    WindowDecisionKind,
    classify_hes_terminal_outcome,
    evaluate_batch_commands,
    evaluate_window_policy,
)
from energy.mappers.cis import map_cis_wire_to_billing_snapshots
from energy.mappers.hes_commands import (
    HES_COMMAND_CANCEL_EVENT_TYPE,
    HES_COMMAND_REQUESTED_EVENT_TYPE,
    build_hes_cancel_payloads,
    build_hes_dispatch_payloads,
    classify_hes_wire_dispatch_outcome,
)
from energy.mappers.mdms_profile_kafka.command_payloads import build_mdm_result_parts
from energy.use_cases.remote_disconnection.workflow import (
    ACTIVITY_DISPATCH_HES_CHUNK,
    ACTIVITY_EVALUATE_DISCONNECT_WINDOW,
    ACTIVITY_FINALIZE_DISCONNECT_BATCH,
    ACTIVITY_INIT_DISCONNECT_BATCH,
    ACTIVITY_PLAN_DISCONNECT_DISPATCH,
    ACTIVITY_PROCESS_DISCONNECT_RESPONSE,
    ACTIVITY_PROCESS_PAYMENT_SIGNALS,
    DEFAULT_HES_DISPATCH_CHUNK_SIZE,
    REMOTE_DISCONNECT_INBOUND_EVENT_TYPE,
    REMOTE_DISCONNECT_INBOUND_HANDLER_KEY,
    SIGNAL_PAYMENT_CLEARED,
    WORKFLOW_REMOTE_DISCONNECT,
    WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
    DisconnectWorkflowOutcomeStatus,
    DispatchHesChunkRequestDto,
    DispatchHesChunkResultDto,
    EvaluateBatchWindowRequestDto,
    EvaluateBatchWindowResultDto,
    FinalizationReason,
    FinalizeDisconnectBatchRequestDto,
    FinalizeDisconnectBatchResultDto,
    HesDispatchGroupDto,
    InitializeBatchRequestDto,
    InitializeBatchResultDto,
    PlanDispatchRequestDto,
    PlanDispatchResultDto,
    ProcessDisconnectResponseInput,
    ProcessDisconnectResponseOutcomeDto,
    ProcessPaymentSignalsRequestDto,
    ProcessPaymentSignalsResultDto,
    RemoteDisconnectInboundOutcome,
)
from ingress import (
    InboundBindingConfig,
    InboundClaimCheckInput,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
    InboundTransport,
    run_single_inbound_claim_check,
)
from runtime.worker import RuntimeContext
from seedwork import (
    ConflictError,
    DomainError,
    ErrorCategory,
    JsonDict,
    NotFoundError,
    RateLimitedError,
    Result,
    TransientError,
    ValidationError,
    utc_now,
)
from storage.ports import ObjectStoragePort
from strace import TraceRecordLink, TraceRecordLinkRepositoryPort
from temporal import (
    ActivityQueueTarget,
    WorkflowTaskQueue,
    activity_tier,
    raise_temporal_for_domain_error,
    raise_temporal_retryable_error,
)

logger = structlog.get_logger(__name__)

_BATCH_PAGE_SIZE = 5000
_FINALIZE_FLUSH_CHUNK_SIZE = 200
_DELIVERY_ALREADY_IN_FLIGHT_CODE = "DELIVERY_ALREADY_IN_FLIGHT"
_DELIVERY_STALE_IN_FLIGHT_CODE = "DELIVERY_STALE_IN_FLIGHT_REQUIRES_RECONCILIATION"
_DEFAULT_MDM_SOURCE_SYSTEM = "oracle_mdm"
_ORPHAN_DISCONNECT_RESPONSE_CODE = "DISCONNECT_RESPONSE_ORPHAN_COMMAND"
_HES_CMD_IDEMPOTENCY_PREFIX = "hes_cmd"
_HES_CANCEL_IDEMPOTENCY_PREFIX = "hes_cancel"
_HES_CMD_ERROR_PREFIX = "HES_CMD"
_HES_CANCEL_ERROR_PREFIX = "HES_CANCEL"
_HES_TARGET_LABEL = "HES"
_HES_ACK_ID_FIELD = "hes_command_id"
_MDM_RESULT_ERROR_PREFIX = "MDM_RESULT"
_MDM_RESULT_TARGET_LABEL = "MDM"
_MDM_RESULT_EVENT_TYPE_PREFIX = "mdm.command"


# ---------------------------------------------------------------------------
# Pure Parsing, Correlation & Retry Helpers
# ---------------------------------------------------------------------------


def _const_clock(ts: datetime) -> Callable[[], datetime]:
    return lambda: ts


def _heartbeat(detail: object) -> None:
    if activity.in_activity():
        activity.heartbeat(detail)


def _ensure_utc(
    value: datetime | str | None, *, fallback_clock: Callable[[], datetime]
) -> datetime:
    if value is None:
        return fallback_clock().astimezone(UTC)
    if isinstance(value, str):
        parsed = _parse_optional_iso_utc(value)
        return parsed if parsed is not None else fallback_clock().astimezone(UTC)
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _is_retryable_delivery_error(err: DomainError) -> bool:
    return (
        isinstance(err, (TransientError, RateLimitedError))
        or bool(err.retryable)
        or err.code == _DELIVERY_ALREADY_IN_FLIGHT_CODE
    )


def _raise_for_retryable_delivery_error(err: DomainError) -> NoReturn:
    if err.code == _DELIVERY_ALREADY_IN_FLIGHT_CODE:
        raise_temporal_retryable_error(code=err.code, message=err.message)
    raise_temporal_for_domain_error(err)


def _parse_optional_iso_utc(raw: object) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    normalized = raw.strip()
    if normalized.endswith("Z"):
        normalized = f"{normalized[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _parse_command_transport(raw: object, default: ConnectionProtocol) -> ConnectionProtocol:
    if isinstance(raw, str) and raw.strip():
        try:
            return ConnectionProtocol(raw.strip().upper())
        except ValueError:
            return default
    return default


def _parse_response_mode(raw: object) -> CommandResponseMode:
    if isinstance(raw, str) and raw.strip():
        try:
            return CommandResponseMode(raw.strip().upper())
        except ValueError:
            return CommandResponseMode.AGGREGATED_FINAL
    return CommandResponseMode.AGGREGATED_FINAL


def _parse_command_type(raw: object) -> DeviceCommandType:
    if isinstance(raw, str) and raw.strip():
        try:
            return DeviceCommandType(raw.strip().upper())
        except ValueError:
            return DeviceCommandType.REMOTE_DISCONNECT
    return DeviceCommandType.REMOTE_DISCONNECT


def _clean_str(value: object) -> str | None:
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def extract_disconnect_correlation_key(message: InboundMessage) -> str | None:
    """Return ``{vendor}:{hes_command_id}`` or fallback ``command_id`` for WorkflowLink binding."""
    payload = message.payload
    hes_vendor = _clean_str(payload.get("hes_vendor"))
    hes_cmd_id = _clean_str(payload.get("hes_command_id"))
    cmd_id = _clean_str(payload.get("command_id"))
    if hes_vendor and hes_cmd_id:
        return f"{hes_vendor.lower()}:{hes_cmd_id}"
    if cmd_id:
        return cmd_id
    if hes_cmd_id and message.source_system and message.source_system.strip():
        return f"{message.source_system.strip().lower()}:{hes_cmd_id}"
    return _clean_str(payload.get("correlation_key"))


def extract_disconnect_vendor(message: InboundMessage) -> str | None:
    """Return normalized HES vendor for unbound stream correlation scoping, or None."""
    payload = message.payload
    hes_vendor = _clean_str(payload.get("hes_vendor")) or _clean_str(payload.get("vendor"))
    return hes_vendor.lower() if hes_vendor else None


def parse_hes_response_payload(
    payload: JsonDict,
) -> tuple[DeviceCommandStatus, DisconnectReasonCode, str]:
    """Normalize an inbound HES response JSON payload into a canonical terminal outcome."""
    raw_status = str(payload.get("status") or payload.get("outcome") or "")
    raw_reason = str(payload.get("reason_code") or payload.get("error_code") or "")
    detail = str(
        payload.get("detail") or payload.get("message") or payload.get("outcome_detail") or ""
    )
    return classify_hes_terminal_outcome(
        raw_status=raw_status,
        raw_reason=raw_reason,
        detail=detail,
        default_success_detail="HES confirmed asynchronous meter disconnection.",
        missing_status_detail="HES response omitted required 'status' field (fail-closed).",
        failure_prefix="HES reported failure status",
    )


def _build_batch_commands(
    *,
    batch_id: str,
    external_batch_id: str,
    raw_items: Sequence[object],
    default_expires_at_utc: datetime,
    now_utc: datetime,
) -> list[DeviceCommand]:
    commands: list[DeviceCommand] = []
    seen_ext_ids: set[str] = set()
    for idx, item in enumerate(raw_items):
        if idx % 500 == 0:
            _heartbeat(("init", idx))
        if not isinstance(item, dict):
            raise_temporal_for_domain_error(
                ValidationError(
                    code="INVALID_COMMAND_ITEM",
                    message=f"Command item at index {idx} must be a JSON object.",
                    remediation_hint="Ensure every command item has meter_serial.",
                )
            )
        meter_serial = _clean_str(item.get("meter_serial"))
        if not meter_serial:
            raise_temporal_for_domain_error(
                ValidationError(
                    code="MISSING_METER_SERIAL",
                    message=f"Command item at index {idx} is missing non-empty 'meter_serial'.",
                    remediation_hint="Include 'meter_serial' on every command entry.",
                )
            )
        ext_cmd_id = (
            _clean_str(item.get("external_command_id"))
            or _clean_str(item.get("command_id"))
            or f"{external_batch_id}:{idx}:{meter_serial}"
        )
        if ext_cmd_id in seen_ext_ids:
            ext_cmd_id = f"{ext_cmd_id}:{idx}"
        seen_ext_ids.add(ext_cmd_id)

        item_exp = _parse_optional_iso_utc(item.get("expires_at_utc"))
        cmd_exp = (
            item_exp if (item_exp is not None and item_exp > now_utc) else default_expires_at_utc
        )
        cmd_res = DeviceCommand.create(
            batch_id=batch_id,
            external_command_id=ext_cmd_id,
            meter_serial=meter_serial,
            service_point_code=_clean_str(item.get("service_point_code")),
            account_number=_clean_str(item.get("account_number")),
            expires_at_utc=cmd_exp,
        )
        if cmd_res.is_err:
            raise_temporal_for_domain_error(cmd_res.unwrap_err())
        commands.append(cmd_res.unwrap())
    return commands


def _parse_vendor_key(correlation_key: str) -> tuple[str, str] | None:
    if ":" not in correlation_key:
        return None
    vendor, hes_cmd_id = correlation_key.split(":", 1)
    if vendor.strip() and hes_cmd_id.strip():
        return vendor.strip().lower(), hes_cmd_id.strip()
    return None


class MdmResultEventKind(StrEnum):
    """Canonical outbound MDM result event kinds emitted by remote disconnect activities."""

    COMMAND_RESULT = "COMMAND_RESULT"
    BATCH_COMPLETED = "BATCH_COMPLETED"
    AGGREGATED_FINAL = "AGGREGATED_FINAL"


def _require_aware_utc(dt: datetime, name: str) -> None:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware UTC")


@dataclass(frozen=True)
class HesCommandDispatchResult:
    """Typed result returned when dispatching a remote meter command to a vendor HES."""

    hes_vendor: str
    hes_connection_id: str | None
    hes_transport: ConnectionProtocol
    hes_command_id: str
    dispatch_mode: HesDispatchMode
    dispatched_at_utc: datetime
    terminal_status: DeviceCommandStatus | None = None
    outcome_reason_code: DisconnectReasonCode | None = None
    outcome_detail: str | None = None
    delivery_ledger_id: str | None = None
    was_idempotent_replay: bool = False

    def __post_init__(self) -> None:
        if not self.hes_vendor.strip() or not self.hes_command_id.strip():
            raise ValueError("hes_vendor and hes_command_id must be non-empty")
        _require_aware_utc(self.dispatched_at_utc, "dispatched_at_utc")


@dataclass(frozen=True)
class HesCommandCancelResult:
    """Best-effort HES command cancellation receipt on TTL expiry or operator cancel."""

    hes_vendor: str
    hes_command_id: str
    cancelled: bool
    detail: str
    delivery_ledger_id: str | None = None


async def fetch_cis_billing_snapshots(
    client: BatchKeyLookupClientPort,
    account_numbers: tuple[str, ...],
    *,
    correlation_id: str,
) -> Result[dict[str, MeterBillingStatusSnapshot], DomainError]:
    """Fetch CIS wire records via Root-2 lookup client and map via pure Energy CIS mapper."""
    res = await client.fetch_records_by_keys(account_numbers, correlation_id=correlation_id)
    if res.is_err:
        return Result.fail(res.unwrap_err())
    return Result.ok(map_cis_wire_to_billing_snapshots(res.unwrap()))


async def dispatch_hes_device_command(
    transport: CommandRouterPort,
    *,
    batch_id: str,
    command: DeviceCommand,
    hes_vendor: str,
    hes_device_id: str,
    hes_connection_id: str | None,
    command_type: DeviceCommandType,
    correlation_id: str,
    expires_at_utc: datetime,
) -> Result[HesCommandDispatchResult, DomainError]:
    """Map DeviceCommand -> pure payloads -> Root-2 command transport and classify outcome."""
    rest_payload, kafka_payload = build_hes_dispatch_payloads(
        batch_id=batch_id,
        command=command,
        hes_vendor=hes_vendor,
        hes_device_id=hes_device_id,
        command_type=command_type,
        correlation_id=correlation_id,
        expires_at_utc=expires_at_utc,
    )
    wire_req = WireCommandDispatchRequest(
        batch_id=batch_id,
        command_id=command.id,
        partition_key=command.meter_serial,
        vendor=hes_vendor.strip().lower(),
        connection_id=hes_connection_id,
        entity_type=EnergyEntity.DEVICE_COMMAND_BATCH.value,
        correlation_id=correlation_id,
        rest_payload=rest_payload,
        kafka_payload=kafka_payload,
        idempotency_prefix=_HES_CMD_IDEMPOTENCY_PREFIX,
        event_type=HES_COMMAND_REQUESTED_EVENT_TYPE,
        error_code_prefix=_HES_CMD_ERROR_PREFIX,
        target_label_prefix=_HES_TARGET_LABEL,
        ack_id_field=_HES_ACK_ID_FIELD,
    )
    res = await transport.dispatch_command(wire_req)
    if res.is_err:
        return Result.fail(res.unwrap_err())
    out = res.unwrap()
    dispatch_mode, terminal_tuple = classify_hes_wire_dispatch_outcome(
        hes_transport=out.transport,
        http_status_code=out.http_status_code,
        response_payload_json=out.response_payload_json,
    )
    return Result.ok(
        HesCommandDispatchResult(
            hes_vendor=out.vendor,
            hes_connection_id=out.connection_id,
            hes_transport=out.transport,
            hes_command_id=out.external_command_id,
            dispatch_mode=dispatch_mode,
            dispatched_at_utc=out.dispatched_at_utc,
            terminal_status=terminal_tuple[0] if terminal_tuple is not None else None,
            outcome_reason_code=terminal_tuple[1] if terminal_tuple is not None else None,
            outcome_detail=terminal_tuple[2] if terminal_tuple is not None else None,
            delivery_ledger_id=out.delivery_ledger_id,
            was_idempotent_replay=out.was_idempotent_replay,
        )
    )


async def cancel_hes_device_command(
    transport: CommandRouterPort,
    *,
    batch_id: str,
    command: DeviceCommand,
    reason: str,
    correlation_id: str,
) -> Result[HesCommandCancelResult, DomainError]:
    """Map DeviceCommand -> pure cancel payloads -> Root-2 command transport."""
    rest_payload, kafka_payload = build_hes_cancel_payloads(
        batch_id=batch_id,
        command=command,
        reason=reason,
        correlation_id=correlation_id,
    )
    wire_req = WireCommandCancelRequest(
        batch_id=batch_id,
        command_id=command.id,
        external_command_id=(command.hes_command_id or command.id).strip(),
        partition_key=command.meter_serial,
        vendor=(command.hes_vendor or "").strip().lower(),
        connection_id=command.hes_connection_id,
        entity_type=EnergyEntity.DEVICE_COMMAND_BATCH.value,
        correlation_id=correlation_id,
        rest_payload=rest_payload,
        kafka_payload=kafka_payload,
        idempotency_prefix=_HES_CANCEL_IDEMPOTENCY_PREFIX,
        event_type=HES_COMMAND_CANCEL_EVENT_TYPE,
        error_code_prefix=_HES_CANCEL_ERROR_PREFIX,
        target_label_prefix=_HES_TARGET_LABEL,
    )
    res = await transport.cancel_command(wire_req)
    if res.is_err:
        return Result.fail(res.unwrap_err())
    out = res.unwrap()
    return Result.ok(
        HesCommandCancelResult(
            hes_vendor=out.vendor,
            hes_command_id=out.external_command_id,
            cancelled=out.cancelled,
            detail=out.detail,
            delivery_ledger_id=out.delivery_ledger_id,
        )
    )


async def deliver_mdm_command_result(
    transport: ResultDeliveryTransportPort,
    *,
    batch: DeviceCommandBatch,
    commands: tuple[DeviceCommand, ...],
    event_kind: str,
    idempotency_key: str,
    correlation_id: str,
) -> Result[DeliveryReceipt, DomainError]:
    """Serialize DeviceCommandBatch via pure mapper and deliver through Root-2 result transport."""
    serialized_parts = build_mdm_result_parts(
        batch=batch,
        commands=commands,
        event_kind=event_kind,
        correlation_id=correlation_id,
    )
    wire_parts = tuple(
        ResultPayloadPart(
            payload_dict=p.payload_dict,
            payload_bytes=p.payload_bytes,
            record_count=p.record_count,
        )
        for p in serialized_parts
    )
    return await transport.deliver(
        ResultDeliveryRequest(
            batch_id=batch.id,
            external_batch_id=batch.external_batch_id,
            source_system=batch.source_system,
            result_transport=batch.callback_transport,
            result_target=batch.callback_target,
            entity_type=EnergyEntity.DEVICE_COMMAND_BATCH.value,
            event_kind=event_kind,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
            command_count=len(commands),
            parts=wire_parts,
            connection_category=EnergyConnectionCategory.MDM.value,
            default_kafka_topic=ENERGY_MDM_RESULT_TOPIC,
            error_code_prefix=_MDM_RESULT_ERROR_PREFIX,
            target_label=_MDM_RESULT_TARGET_LABEL,
            event_type_prefix=_MDM_RESULT_EVENT_TYPE_PREFIX,
        )
    )


# ---------------------------------------------------------------------------
# Activities & Inbound Response Processor
# ---------------------------------------------------------------------------


class RemoteDisconnectActivities:
    """Cohesive activity handler for Step 1 (Send to HES) and Step 2 (Receive from HES)."""

    def __init__(
        self,
        *,
        ctx: RuntimeContext | None = None,
        policy_repo: DisconnectPolicyRepositoryPort,
        calendar_repo: CalendarRepositoryPort,
        command_repo: DeviceCommandRepositoryPort,
        raw_event_repo: RawEventAuditRepositoryPort,
        object_storage: ObjectStoragePort,
        meter_asset_repo: MeterAssetRepositoryPort,
        meter_hes_binding_repo: MeterHesBindingRepositoryPort,
        service_point_repo: ServicePointRepositoryPort,
        consumer_repo: ConsumerRepositoryPort,
        meter_event_repo: MeterEventRepositoryPort,
        hes_command_transport: CommandRouterPort,
        cis_billing_client: BatchKeyLookupClientPort,
        mdm_result_transport: ResultDeliveryTransportPort,
        correlation_repo: CorrelationRepositoryPort | None = None,
        workflow_link_repo: WorkflowLinkRepositoryPort | None = None,
        trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._ctx = ctx
        self._policy_repo = policy_repo
        self._calendar_repo = calendar_repo
        self._command_repo = command_repo
        self._raw_event_repo = raw_event_repo
        self._object_storage = object_storage
        self._meter_asset_repo = meter_asset_repo
        self._meter_hes_binding_repo = meter_hes_binding_repo
        self._service_point_repo = service_point_repo
        self._consumer_repo = consumer_repo
        self._meter_event_repo = meter_event_repo
        self._hes_command_transport = hes_command_transport
        self._cis_billing_client = cis_billing_client
        self._mdm_result_transport = mdm_result_transport
        self._correlation_repo = (
            correlation_repo
            if correlation_repo is not None
            else (ctx.correlation_repo if ctx is not None else None)
        )
        self._workflow_link_repo = (
            workflow_link_repo
            if workflow_link_repo is not None
            else (ctx.workflow_link_repo if ctx is not None else None)
        )
        self._trace_record_link_repo = (
            trace_record_link_repo
            if trace_record_link_repo is not None
            else (ctx.trace_record_link_repo if ctx is not None else None)
        )
        self._clock: Callable[[], datetime] = (
            clock if clock is not None else (ctx.clock if ctx is not None else utc_now)
        )

    # --- Shared internal helpers ---

    async def _load_batch_or_raise(
        self, batch_id: str, *, remediation_hint: str
    ) -> DeviceCommandBatch:
        batch = await self._command_repo.get_batch_by_id(batch_id)
        if batch is None:
            raise_temporal_for_domain_error(
                NotFoundError(
                    code="COMMAND_BATCH_NOT_FOUND",
                    message=f"DeviceCommandBatch '{batch_id}' not found.",
                    remediation_hint=remediation_hint,
                )
            )
        return batch

    async def _load_active_policy(self, policy_key: str) -> DisconnectPolicy:
        clean_key = policy_key.strip().lower()
        existing = await self._policy_repo.get_policy(clean_key)
        if existing is None:
            raise_temporal_for_domain_error(
                NotFoundError(
                    code="DISCONNECT_POLICY_NOT_FOUND_OR_INACTIVE",
                    message=(
                        f"Active remote disconnect policy '{clean_key}' was not found or has "
                        "been deactivated."
                    ),
                    remediation_hint=(
                        "Create or re-activate the policy in Workflows -> Policies before "
                        "retrying this batch."
                    ),
                )
            )
        return existing

    async def _load_all_batch_commands(self, batch_id: str) -> list[DeviceCommand]:
        collected: list[DeviceCommand] = []
        offset = 0
        while True:
            page = await self._command_repo.list_commands_by_batch(
                batch_id, limit=_BATCH_PAGE_SIZE, offset=offset
            )
            collected.extend(page)
            if len(page) < _BATCH_PAGE_SIZE:
                break
            offset += len(page)
        return collected

    async def _load_raw_event_with_payload(
        self, *, raw_event_id: str, bronze_uri: str | None
    ) -> Result[tuple[RawEventAudit | None, JsonDict], DomainError]:
        resolved_uri = bronze_uri
        raw_event: RawEventAudit | None = None
        if raw_event_id.strip():
            raw_event = await self._raw_event_repo.get_by_id(raw_event_id)
            if raw_event is not None:
                if raw_event.request_payload_json is not None:
                    return Result.ok((raw_event, dict(raw_event.request_payload_json)))
                if raw_event.bronze_uri:
                    resolved_uri = raw_event.bronze_uri
            elif not resolved_uri:
                return Result.fail(
                    NotFoundError(
                        code="RAW_EVENT_NOT_FOUND",
                        message=f"RawEventAudit '{raw_event_id}' was not found.",
                        remediation_hint="Ensure inbound event is persisted prior to workflow dispatch.",
                    )
                )
        if not resolved_uri:
            return Result.fail(
                ValidationError(
                    code="MISSING_RAW_EVENT_PAYLOAD",
                    message="Neither inline request_payload_json nor bronze_uri is available.",
                    remediation_hint="Provide a persisted raw_event_id or bronze_uri Claim-Check.",
                )
            )
        bytes_res = await self._object_storage.get_bytes(resolved_uri)
        if bytes_res.is_err:
            return Result.fail(bytes_res.unwrap_err())
        try:
            parsed: object = json.loads(bytes_res.unwrap().decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_RAW_EVENT_JSON",
                    message=f"Inbound payload at '{resolved_uri}' is not valid JSON: {exc}",
                    remediation_hint="Inspect the raw Bronze object for malformed JSON.",
                )
            )
        if not isinstance(parsed, dict):
            return Result.fail(
                ValidationError(
                    code="INVALID_RAW_EVENT_SHAPE",
                    message="Inbound command payload root must be a JSON object.",
                    remediation_hint="Send a JSON object containing command batch fields.",
                )
            )
        return Result.ok((raw_event, {str(k): v for k, v in parsed.items()}))

    async def _mark_raw_event_normalized(self, raw_event_id: str | None, now_utc: datetime) -> None:
        if not raw_event_id or not raw_event_id.strip():
            return
        raw_event = await self._raw_event_repo.get_by_id(raw_event_id)
        if raw_event is None or raw_event.status is RawEventStatus.NORMALIZED:
            return
        processed_at = max(now_utc, raw_event.received_at_utc)
        norm_res = raw_event.mark_normalized(processed_at_utc=processed_at)
        if norm_res.is_err:
            err = norm_res.unwrap_err()
            logger.error(
                "disconnect_raw_event_normalize_transition_failed",
                raw_event_id=raw_event_id,
                current_status=raw_event.status.value,
                error_code=err.code,
                error=err.message,
            )
            return
        save_res = await self._raw_event_repo.save(norm_res.unwrap())
        if save_res.is_err:
            logger.error(
                "disconnect_raw_event_normalize_save_failed",
                raw_event_id=raw_event_id,
                error=save_res.unwrap_err().message,
            )

    async def _deliver_streaming_result(
        self, *, batch: DeviceCommandBatch, cmd: DeviceCommand, correlation_id: str
    ) -> DeviceCommand:
        if (
            batch.response_mode is not CommandResponseMode.STREAMING
            or cmd.mdm_callback_delivery_id is not None
        ):
            return cmd
        cb_res = await deliver_mdm_command_result(
            self._mdm_result_transport,
            batch=batch,
            commands=(cmd,),
            event_kind=MdmResultEventKind.COMMAND_RESULT.value,
            idempotency_key=f"mdm-cb:{batch.id}:{cmd.id}",
            correlation_id=correlation_id,
        )
        if cb_res.is_err:
            err = cb_res.unwrap_err()
            if _is_retryable_delivery_error(err):
                _raise_for_retryable_delivery_error(err)
            logger.error(
                "disconnect_streaming_result_failed",
                batch_id=batch.id,
                command_id=cmd.id,
                error_code=err.code,
                error=err.message,
            )
            return cmd
        updated = replace(cmd, mdm_callback_delivery_id=cb_res.unwrap().delivery_ledger_id)
        save_res = await self._command_repo.save_commands((updated,))
        if save_res.is_err:
            raise_temporal_for_domain_error(save_res.unwrap_err())
        saved_cmds = save_res.unwrap()
        return saved_cmds[0] if saved_cmds else updated

    async def _deliver_final_batch_result(
        self,
        *,
        batch: DeviceCommandBatch,
        commands: Sequence[DeviceCommand],
        correlation_id: str,
    ) -> tuple[bool, str | None]:
        event_kind = (
            MdmResultEventKind.BATCH_COMPLETED.value
            if batch.response_mode is CommandResponseMode.STREAMING
            else MdmResultEventKind.AGGREGATED_FINAL.value
        )
        cb_res = await deliver_mdm_command_result(
            self._mdm_result_transport,
            batch=batch,
            commands=tuple(commands),
            event_kind=event_kind,
            idempotency_key=f"mdm-cb-final:{batch.id}",
            correlation_id=correlation_id,
        )
        if cb_res.is_ok:
            return True, cb_res.unwrap().delivery_ledger_id
        cb_err = cb_res.unwrap_err()
        if _is_retryable_delivery_error(cb_err):
            _raise_for_retryable_delivery_error(cb_err)
        logger.error(
            "disconnect_final_result_failed",
            batch_id=batch.id,
            event_kind=event_kind,
            error_code=cb_err.code,
            error=cb_err.message,
        )
        return False, None

    async def _sweep_and_deliver_final_results(
        self,
        *,
        batch: DeviceCommandBatch,
        correlation_id: str,
    ) -> tuple[bool, str | None]:
        """Sweep any unsent streaming command results and deliver the idempotent final batch result."""
        final_commands = await self._load_all_batch_commands(batch.id)
        if batch.response_mode is CommandResponseMode.STREAMING:
            swept: list[DeviceCommand] = []
            for idx, final_cmd in enumerate(final_commands):
                if final_cmd.mdm_callback_delivery_id is None:
                    _heartbeat(("finalize_stream_sweep", idx))
                    swept.append(
                        await self._deliver_streaming_result(
                            batch=batch,
                            cmd=final_cmd,
                            correlation_id=correlation_id,
                        )
                    )
                else:
                    swept.append(final_cmd)
            final_commands = swept
        return await self._deliver_final_batch_result(
            batch=batch,
            commands=final_commands,
            correlation_id=correlation_id,
        )

    async def _register_payment_group_correlation(
        self, *, batch: DeviceCommandBatch, cmd: DeviceCommand, now_utc: datetime
    ) -> None:
        """Register pre-dispatch account_number group correlation for mid-window payment_cleared."""
        if (
            self._correlation_repo is None
            or not batch.temporal_workflow_id
            or not cmd.account_number
        ):
            return
        corr_res = await self._correlation_repo.register(
            WorkflowCorrelation.create(
                module_name=ENERGY_MODULE_NAME,
                correlation_key=cmd.id,
                group_key=cmd.account_number,
                workflow_id=batch.temporal_workflow_id,
                workflow_type=WORKFLOW_REMOTE_DISCONNECT,
                signal_name=SIGNAL_PAYMENT_CLEARED,
                expires_at_utc=cmd.expires_at_utc,
                clock=_const_clock(now_utc),
            )
        )
        if corr_res.is_err:
            raise_temporal_for_domain_error(corr_res.unwrap_err())

    async def _mark_payment_group_correlation_terminal(
        self, *, command_id: str, now_utc: datetime
    ) -> None:
        if self._correlation_repo is None:
            return
        term_res = await self._correlation_repo.mark_terminal(
            module_name=ENERGY_MODULE_NAME,
            correlation_key=command_id,
            updated_at_utc=now_utc,
        )
        if term_res.is_err:
            raise_temporal_for_domain_error(term_res.unwrap_err())

    async def _register_async_hes_workflow_link(
        self,
        *,
        batch: DeviceCommandBatch,
        cmd: DeviceCommand,
        hes_vendor: str,
        hes_command_id: str,
        hes_connection_id: str | None,
        now_utc: datetime,
    ) -> None:
        """Register Root-1 WorkflowLink linking Step 1 -> Step 2 (Receive from HES)."""
        if not batch.temporal_workflow_id:
            return
        vendor = hes_vendor.strip().lower()
        corr_key = f"{vendor}:{hes_command_id.strip()}"
        if self._ctx is not None:
            reg_res = await self._ctx.register_outbound_correlation(
                module_name=ENERGY_MODULE_NAME,
                root_workflow_id=batch.temporal_workflow_id,
                parent_workflow_id=batch.temporal_workflow_id,
                parent_workflow_type=WORKFLOW_REMOTE_DISCONNECT,
                child_workflow_type=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
                correlation_key=corr_key,
                secondary_key=cmd.id,
                item_label=cmd.meter_serial,
                waiting_on_label=vendor,
                root_trace_id=batch.trace_id,
                connection_id=hes_connection_id,
                vendor=vendor,
                expires_at_utc=cmd.expires_at_utc,
                now_utc=now_utc,
            )
            if reg_res.is_err:
                raise_temporal_for_domain_error(reg_res.unwrap_err())
            return
        if self._workflow_link_repo is not None:
            link = WorkflowLink.create(
                module_name=ENERGY_MODULE_NAME,
                root_workflow_id=batch.temporal_workflow_id,
                parent_workflow_id=batch.temporal_workflow_id,
                parent_workflow_type=WORKFLOW_REMOTE_DISCONNECT,
                child_workflow_type=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
                correlation_key=corr_key,
                secondary_key=cmd.id,
                item_label=cmd.meter_serial,
                waiting_on_label=vendor,
                root_trace_id=batch.trace_id,
                connection_id=hes_connection_id,
                vendor=vendor,
                expires_at_utc=cmd.expires_at_utc,
                clock=_const_clock(now_utc),
            )
            reg_res = await self._workflow_link_repo.register_links((link,))
            if reg_res.is_err:
                raise_temporal_for_domain_error(reg_res.unwrap_err())

    async def _record_command_trace_links(
        self,
        *,
        trace_id: str | None,
        commands: Sequence[DeviceCommand],
        now_utc: datetime,
        delivery_status_override: str | None = None,
    ) -> None:
        if (
            self._trace_record_link_repo is None
            or not trace_id
            or not trace_id.strip()
            or not commands
        ):
            return
        links = tuple(
            TraceRecordLink.create(
                trace_id=trace_id,
                entity_key=EnergyEntity.DEVICE_COMMAND.explorer_key,
                record_id=cmd.id,
                display_key=cmd.external_command_id,
                secondary_key=cmd.meter_serial,
                summary=cmd.outcome_reason_code.value if cmd.outcome_reason_code else None,
                status=cmd.status.value,
                delivery_status=(
                    delivery_status_override
                    if delivery_status_override is not None
                    else (
                        DeliveryStatus.DELIVERED.value
                        if cmd.mdm_callback_delivery_id
                        else (
                            DeliveryStatus.IN_FLIGHT.value
                            if cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC
                            else None
                        )
                    )
                ),
                created_at_utc=now_utc,
            )
            for cmd in commands
        )
        res = await self._trace_record_link_repo.bulk_upsert(links)
        if res.is_err:
            logger.error(
                "disconnect_trace_record_links_upsert_failed",
                trace_id=trace_id,
                count=len(links),
                error_code=res.unwrap_err().code,
            )

    async def _best_effort_hes_cancel(
        self, *, batch_id: str, cmd: DeviceCommand, reason: str, correlation_id: str
    ) -> None:
        cancel_res = await cancel_hes_device_command(
            self._hes_command_transport,
            batch_id=batch_id,
            command=cmd,
            reason=reason,
            correlation_id=correlation_id,
        )
        if cancel_res.is_err:
            logger.error(
                "disconnect_hes_best_effort_cancel_failed",
                batch_id=batch_id,
                command_id=cmd.id,
                hes_command_id=cmd.hes_command_id,
                error=cancel_res.unwrap_err().message,
            )

    # --- Step 1 Activities (Send to HES) ---

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_INIT_DISCONNECT_BATCH)
    async def initialize_disconnect_batch(
        self, req: InitializeBatchRequestDto
    ) -> InitializeBatchResultDto:
        """Materialize a durable DeviceCommandBatch and per-meter DeviceCommands idempotently."""
        now_utc = _ensure_utc(req.now_utc, fallback_clock=self._clock)
        existing = await self._command_repo.get_batch_by_workflow_id(req.workflow_id)
        if existing is not None:
            return InitializeBatchResultDto(
                batch_id=existing.id,
                external_batch_id=existing.external_batch_id,
                total_count=existing.total_count,
                expires_at_utc=existing.expires_at_utc.astimezone(UTC).isoformat(),
                policy_key=existing.policy_key,
                already_terminal=existing.is_terminal,
            )

        loaded_res = await self._load_raw_event_with_payload(
            raw_event_id=req.raw_event_id, bronze_uri=req.bronze_uri
        )
        if loaded_res.is_err:
            raise_temporal_for_domain_error(loaded_res.unwrap_err())
        raw_event, payload = loaded_res.unwrap()

        effective_policy_key = (_clean_str(payload.get("policy_key")) or req.policy_key).lower()
        policy = await self._load_active_policy(effective_policy_key)

        external_batch_id = (
            _clean_str(payload.get("batch_id"))
            or _clean_str(payload.get("external_batch_id"))
            or req.correlation_id.strip()
            or req.workflow_id
        )
        source_system = (
            _clean_str(payload.get("source_system"))
            or (
                raw_event.source_system.strip()
                if raw_event is not None and raw_event.source_system.strip()
                else None
            )
            or _clean_str(req.endpoint_slug)
            or _DEFAULT_MDM_SOURCE_SYSTEM
        ).lower()

        existing_by_ext = await self._command_repo.get_batch_by_external_id(
            source_system=source_system, external_batch_id=external_batch_id
        )
        if existing_by_ext is not None:
            if (
                existing_by_ext.temporal_workflow_id is not None
                and existing_by_ext.temporal_workflow_id != req.workflow_id
            ):
                raise_temporal_for_domain_error(
                    ConflictError(
                        code="DUPLICATE_EXTERNAL_BATCH_ACTIVE",
                        message=(
                            f"Batch '{external_batch_id}' for '{source_system}' is already owned "
                            f"by workflow '{existing_by_ext.temporal_workflow_id}'."
                        ),
                        remediation_hint=(
                            "Track or signal the existing workflow instead of starting a duplicate."
                        ),
                    )
                )
            return InitializeBatchResultDto(
                batch_id=existing_by_ext.id,
                external_batch_id=existing_by_ext.external_batch_id,
                total_count=existing_by_ext.total_count,
                expires_at_utc=existing_by_ext.expires_at_utc.astimezone(UTC).isoformat(),
                policy_key=existing_by_ext.policy_key,
                already_terminal=existing_by_ext.is_terminal,
            )

        raw_items = payload.get("commands")
        if raw_items is None:
            raw_items = payload.get("meters")
        if not isinstance(raw_items, list) or not raw_items:
            raise_temporal_for_domain_error(
                ValidationError(
                    code="EMPTY_DISCONNECT_COMMANDS",
                    message=(
                        "Inbound disconnect batch payload must include a non-empty 'commands' or "
                        "'meters' array."
                    ),
                    remediation_hint="Supply at least one meter entry with 'meter_serial'.",
                )
            )

        source_transport = _parse_command_transport(
            payload.get("source_transport") or req.source_transport, ConnectionProtocol.WEBHOOK
        )
        callback_transport = _parse_command_transport(
            payload.get("callback_transport"), source_transport
        )
        callback_target = (
            _clean_str(payload.get("callback_target"))
            or _clean_str(payload.get("callback_url"))
            or _clean_str(payload.get("callback_topic"))
        )
        parsed_expires = _parse_optional_iso_utc(payload.get("expires_at_utc"))
        expires_at_utc = (
            parsed_expires
            if parsed_expires is not None and parsed_expires > now_utc
            else now_utc + timedelta(minutes=policy.default_command_ttl_minutes)
        )
        trace_id = (
            (raw_event.trace_id if raw_event is not None and raw_event.trace_id else None)
            or _clean_str(req.trace_id)
            or req.correlation_id.strip()
            or req.workflow_id
        )

        batch_res = DeviceCommandBatch.create(
            external_batch_id=external_batch_id,
            source_system=source_system,
            source_transport=source_transport,
            command_type=_parse_command_type(payload.get("command_type")),
            response_mode=_parse_response_mode(payload.get("response_mode")),
            callback_transport=callback_transport,
            callback_target=callback_target,
            expires_at_utc=expires_at_utc,
            policy_key=policy.policy_key,
            total_count=len(raw_items),
            temporal_workflow_id=req.workflow_id,
            trace_id=trace_id,
            raw_event_id=raw_event.id if raw_event is not None else None,
            now_utc=now_utc,
        )
        if batch_res.is_err:
            raise_temporal_for_domain_error(batch_res.unwrap_err())
        batch = batch_res.unwrap()

        commands = _build_batch_commands(
            batch_id=batch.id,
            external_batch_id=external_batch_id,
            raw_items=raw_items,
            default_expires_at_utc=expires_at_utc,
            now_utc=now_utc,
        )
        create_res = await self._command_repo.create_batch_with_commands(batch, commands)
        if create_res.is_err:
            raise_temporal_for_domain_error(create_res.unwrap_err())
        persisted_batch, persisted_cmds = create_res.unwrap()
        for idx, persisted_cmd in enumerate(persisted_cmds):
            if idx % 200 == 0:
                _heartbeat(("init_correlation", idx))
            await self._register_payment_group_correlation(
                batch=persisted_batch, cmd=persisted_cmd, now_utc=now_utc
            )
        await self._record_command_trace_links(
            trace_id=trace_id, commands=persisted_cmds, now_utc=now_utc
        )
        return InitializeBatchResultDto(
            batch_id=persisted_batch.id,
            external_batch_id=persisted_batch.external_batch_id,
            total_count=persisted_batch.total_count,
            expires_at_utc=persisted_batch.expires_at_utc.astimezone(UTC).isoformat(),
            policy_key=persisted_batch.policy_key,
            already_terminal=persisted_batch.is_terminal,
        )

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_EVALUATE_DISCONNECT_WINDOW)
    async def evaluate_disconnect_window(
        self, req: EvaluateBatchWindowRequestDto
    ) -> EvaluateBatchWindowResultDto:
        """Evaluate DB DisconnectPolicy & OperationalCalendarEvents for window clearance."""
        batch = await self._load_batch_or_raise(
            req.batch_id, remediation_hint="Verify the batch was initialized cleanly."
        )
        now_utc = _ensure_utc(req.now_utc, fallback_clock=self._clock)
        effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
        policy = await self._load_active_policy(effective_policy_key)
        calendar_events = await self._calendar_repo.list_events(
            start_date=now_utc.date() - timedelta(days=2), active_only=True
        )
        win_res = evaluate_window_policy(
            now_utc=now_utc,
            policy=policy,
            calendar_events=calendar_events,
            expires_at_utc=batch.expires_at_utc,
        )
        if win_res.decision is WindowDecisionKind.DEFER_UNTIL:
            if (
                not batch.is_terminal
                and batch.status is not DeviceCommandBatchStatus.WAITING_WINDOW
            ):
                tr_res = batch.transition(status=DeviceCommandBatchStatus.WAITING_WINDOW)
                if tr_res.is_err:
                    raise_temporal_for_domain_error(tr_res.unwrap_err())
                save_b = await self._command_repo.save_batch(tr_res.unwrap())
                if save_b.is_err:
                    raise_temporal_for_domain_error(save_b.unwrap_err())
            offset = 0
            while True:
                _heartbeat(("window_defer", offset))
                pending_page = await self._command_repo.list_commands_by_batch_and_status(
                    batch.id, (DeviceCommandStatus.PENDING,), limit=_BATCH_PAGE_SIZE, offset=0
                )
                if not pending_page:
                    break
                waiting_updates: list[DeviceCommand] = []
                for cmd in pending_page:
                    w_res = cmd.mark_waiting_window(
                        reason_code=win_res.reason_code, detail=win_res.detail
                    )
                    if w_res.is_ok:
                        waiting_updates.append(w_res.unwrap())
                if not waiting_updates:
                    break
                save_c = await self._command_repo.save_commands(waiting_updates)
                if save_c.is_err:
                    raise_temporal_for_domain_error(save_c.unwrap_err())
                offset += len(waiting_updates)
                if len(pending_page) < _BATCH_PAGE_SIZE:
                    break
        return EvaluateBatchWindowResultDto(
            decision=win_res.decision.value,
            reason_code=win_res.reason_code.value,
            detail=win_res.detail,
            next_open_utc=(
                win_res.next_open_utc.astimezone(UTC).isoformat()
                if win_res.next_open_utc is not None
                else None
            ),
            window_closes_at_utc=(
                win_res.window_closes_at_utc.astimezone(UTC).isoformat()
                if win_res.window_closes_at_utc is not None
                else None
            ),
            expires_at_utc=batch.expires_at_utc.astimezone(UTC).isoformat(),
        )

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_PLAN_DISCONNECT_DISPATCH)
    async def evaluate_and_plan_disconnect_dispatch(
        self, req: PlanDispatchRequestDto
    ) -> PlanDispatchResultDto:
        """Screen every pending meter for safety, live CIS payment, outages, and HES bindings."""
        batch = await self._load_batch_or_raise(
            req.batch_id, remediation_hint="Verify the batch exists before planning dispatch."
        )
        now_utc = _ensure_utc(req.now_utc, fallback_clock=self._clock)
        effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
        policy = await self._load_active_policy(effective_policy_key)

        if not batch.is_terminal and batch.status is not DeviceCommandBatchStatus.PROCESSING:
            tr_res = batch.transition(status=DeviceCommandBatchStatus.PROCESSING)
            if tr_res.is_err:
                raise_temporal_for_domain_error(tr_res.unwrap_err())
            save_b = await self._command_repo.save_batch(tr_res.unwrap())
            if save_b.is_err:
                raise_temporal_for_domain_error(save_b.unwrap_err())
            batch = save_b.unwrap()

        active_commands: list[DeviceCommand] = []
        offset = 0
        while True:
            _heartbeat(("plan_load", offset))
            page = await self._command_repo.list_commands_by_batch_and_status(
                batch.id,
                (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW),
                limit=_BATCH_PAGE_SIZE,
                offset=offset,
            )
            active_commands.extend(page)
            if len(page) < _BATCH_PAGE_SIZE:
                break
            offset += len(page)
        if not active_commands:
            return PlanDispatchResultDto(groups=(), eligible_count=0, pre_terminal_count=0)

        meter_serials = tuple(dict.fromkeys(c.meter_serial for c in active_commands))
        _heartbeat(("plan_master_data", len(meter_serials)))
        assets_by_serial: dict[str, MeterAsset] = dict(
            await self._meter_asset_repo.get_current_by_serials(meter_serials)
        )
        topologies_by_serial = await self._meter_asset_repo.get_current_topology_by_serials(
            meter_serials
        )
        bindings_by_serial = await self._meter_hes_binding_repo.get_by_serials(meter_serials)
        open_outage_serials = await self._meter_event_repo.list_open_event_meter_serials(
            meter_serials, event_category=MeterEventCategory.OUTAGE
        )

        sp_codes_to_lookup: set[str] = set()
        for cmd in active_commands:
            if cmd.account_number is None:
                asset = assets_by_serial.get(cmd.meter_serial)
                sp_code = cmd.service_point_code or (asset.service_point_code if asset else None)
                if sp_code:
                    sp_codes_to_lookup.add(sp_code)
        sp_map = (
            await self._service_point_repo.get_by_codes(sorted(sp_codes_to_lookup))
            if sp_codes_to_lookup
            else {}
        )
        sp_account_map = {
            code: sp.account_number for code, sp in sp_map.items() if sp.account_number
        }
        resolved_accounts: dict[str, str | None] = {}
        resolved_sp_codes: dict[str, str | None] = {}
        for cmd in active_commands:
            asset = assets_by_serial.get(cmd.meter_serial)
            sp_code = cmd.service_point_code or (asset.service_point_code if asset else None)
            resolved_sp_codes[cmd.id] = sp_code
            resolved_accounts[cmd.id] = cmd.account_number or (
                sp_account_map.get(sp_code) if sp_code else None
            )

        unique_accounts = tuple(
            dict.fromkeys(acct for acct in resolved_accounts.values() if acct is not None)
        )
        consumers_by_account: dict[str, Consumer] = (
            dict(await self._consumer_repo.get_by_account_numbers(unique_accounts))
            if unique_accounts
            else {}
        )
        billing_by_account: dict[str, MeterBillingStatusSnapshot] = {}
        if policy.require_payment_recheck and unique_accounts:
            _heartbeat(("plan_cis_billing", len(unique_accounts)))
            cis_res = await fetch_cis_billing_snapshots(
                self._cis_billing_client,
                unique_accounts,
                correlation_id=req.correlation_id,
            )
            if cis_res.is_ok:
                billing_by_account = cis_res.unwrap()
            else:
                logger.error(
                    "disconnect_cis_billing_check_failed_closed",
                    batch_id=batch.id,
                    account_count=len(unique_accounts),
                    error_code=cis_res.unwrap_err().code,
                    error=cis_res.unwrap_err().message,
                )

        local_date = now_utc.astimezone(ZoneInfo(policy.iana_timezone)).date()
        calendar_events = await self._calendar_repo.list_events(
            start_date=local_date, end_date=local_date, active_only=True
        )
        feeder_moratoriums = {
            ev.scope_key: ev.name
            for ev in calendar_events
            if ev.is_active
            and ev.event_date == local_date
            and ev.scope_key is not None
            and ev.kind in BLACKOUT_CALENDAR_KINDS
        }

        evaluated = evaluate_batch_commands(
            active_commands=active_commands,
            assets_by_serial=assets_by_serial,
            topologies_by_serial=topologies_by_serial,
            bindings_by_serial=bindings_by_serial,
            open_outage_serials=open_outage_serials,
            resolved_accounts=resolved_accounts,
            resolved_sp_codes=resolved_sp_codes,
            consumers_by_account=consumers_by_account,
            billing_by_account=billing_by_account,
            feeder_moratoriums=feeder_moratoriums,
            policy=policy,
            now_utc=now_utc,
            on_progress=lambda idx: _heartbeat(("plan_eval", idx)),
        )
        for cmd_id, cur_st, err_code, err_msg in evaluated.transition_failures:
            logger.error(
                "disconnect_plan_transition_failed",
                batch_id=batch.id,
                command_id=cmd_id,
                current_status=cur_st,
                error_code=err_code,
                error=err_msg,
            )

        if evaluated.updated_commands:
            for save_off in range(0, len(evaluated.updated_commands), _BATCH_PAGE_SIZE):
                _heartbeat(("plan_save", save_off))
                save_res = await self._command_repo.save_commands(
                    evaluated.updated_commands[save_off : save_off + _BATCH_PAGE_SIZE]
                )
                if save_res.is_err:
                    raise_temporal_for_domain_error(save_res.unwrap_err())
            for updated_cmd in evaluated.updated_commands:
                if updated_cmd.is_terminal:
                    await self._mark_payment_group_correlation_terminal(
                        command_id=updated_cmd.id, now_utc=now_utc
                    )
                elif updated_cmd.account_number is not None:
                    await self._register_payment_group_correlation(
                        batch=batch, cmd=updated_cmd, now_utc=now_utc
                    )

        if batch.response_mode is CommandResponseMode.STREAMING:
            for idx, pre_cmd in enumerate(evaluated.pre_terminal_commands):
                if idx % 25 == 0:
                    _heartbeat(("plan_stream_cb", idx))
                await self._deliver_streaming_result(
                    batch=batch, cmd=pre_cmd, correlation_id=req.correlation_id
                )

        groups = tuple(
            HesDispatchGroupDto(
                hes_vendor=hes_vendor,
                hes_connection_id=hes_conn_id,
                pending_count=cnt,
                max_commands_per_min=policy.max_commands_per_hes_per_min,
            )
            for (hes_vendor, hes_conn_id), cnt in sorted(
                evaluated.grouped_counts.items(),
                key=lambda item: (item[0][0], item[0][1] or ""),
            )
        )
        return PlanDispatchResultDto(
            groups=groups,
            eligible_count=sum(g.pending_count for g in groups),
            pre_terminal_count=len(evaluated.pre_terminal_commands),
            chunk_size=DEFAULT_HES_DISPATCH_CHUNK_SIZE,
        )

    @activity_tier((WorkflowTaskQueue.DEFAULT, ActivityQueueTarget.EGRESS))
    @activity.defn(name=ACTIVITY_DISPATCH_HES_CHUNK)
    async def dispatch_hes_command_chunk(
        self, req: DispatchHesChunkRequestDto
    ) -> DispatchHesChunkResultDto:
        """Dispatch one bounded Claim-Check chunk to an HES and register WorkflowLinks for async."""
        batch = await self._load_batch_or_raise(
            req.batch_id, remediation_hint="Verify batch initialization succeeded."
        )
        now_utc = _ensure_utc(req.now_utc, fallback_clock=self._clock)
        safe_limit = max(1, req.limit)
        if req.command_ids:
            chunk_commands = await self._command_repo.get_commands_by_ids(req.command_ids)
            has_more = False
        else:
            fetched = await self._command_repo.list_pending_commands_for_hes(
                batch.id,
                hes_vendor=req.hes_vendor,
                hes_connection_id=req.hes_connection_id,
                limit=safe_limit + 1,
            )
            has_more = len(fetched) > safe_limit
            chunk_commands = fetched[:safe_limit]

        sync_terminal_count = 0
        async_dispatched_count = 0
        failed_count = 0
        processed_count = 0
        trace_id = batch.trace_id or req.correlation_id

        for idx, cmd in enumerate(chunk_commands):
            _heartbeat(("dispatch_chunk", idx))
            if cmd.is_terminal:
                continue
            if cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC:
                async_dispatched_count += 1
                continue
            processed_count += 1

            hes_device_id = cmd.hes_device_id
            hes_connection_id = cmd.hes_connection_id or req.hes_connection_id
            hes_vendor = cmd.hes_vendor or req.hes_vendor
            if not hes_device_id:
                binding = await self._meter_hes_binding_repo.get_by_serial(cmd.meter_serial)
                if binding is None:
                    term_res = cmd.mark_terminal(
                        status=DeviceCommandStatus.FAILED,
                        reason_code=DisconnectReasonCode.FAILED_NO_HES_BINDING,
                        detail="Failed: meter lost HES binding prior to dispatch.",
                        completed_at_utc=now_utc,
                    )
                    if term_res.is_ok:
                        saved = await self._command_repo.save_commands((term_res.unwrap(),))
                        if saved.is_err:
                            raise_temporal_for_domain_error(saved.unwrap_err())
                        if saved.unwrap():
                            await self._deliver_streaming_result(
                                batch=batch,
                                cmd=saved.unwrap()[0],
                                correlation_id=req.correlation_id,
                            )
                        await self._mark_payment_group_correlation_terminal(
                            command_id=cmd.id, now_utc=now_utc
                        )
                    failed_count += 1
                    continue
                hes_device_id = binding.hes_device_id
                hes_vendor = binding.hes_vendor
                hes_connection_id = hes_connection_id or binding.source_connection_id

            dispatch_res = await dispatch_hes_device_command(
                self._hes_command_transport,
                batch_id=batch.id,
                command=cmd,
                hes_vendor=hes_vendor,
                hes_device_id=hes_device_id,
                hes_connection_id=hes_connection_id,
                command_type=batch.command_type,
                correlation_id=req.correlation_id,
                expires_at_utc=cmd.expires_at_utc,
            )
            if dispatch_res.is_err:
                err = dispatch_res.unwrap_err()
                if _is_retryable_delivery_error(err):
                    _raise_for_retryable_delivery_error(err)
                if err.code == _DELIVERY_STALE_IN_FLIGHT_CODE:
                    raise_temporal_for_domain_error(err)
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.FAILED,
                    reason_code=DisconnectReasonCode.FAILED_COMM_ERROR,
                    detail=err.message,
                    completed_at_utc=now_utc,
                    hes_vendor=hes_vendor,
                    hes_connection_id=hes_connection_id,
                    hes_device_id=hes_device_id,
                )
                if term_res.is_ok:
                    saved = await self._command_repo.save_commands((term_res.unwrap(),))
                    if saved.is_err:
                        raise_temporal_for_domain_error(saved.unwrap_err())
                    if saved.unwrap():
                        await self._deliver_streaming_result(
                            batch=batch, cmd=saved.unwrap()[0], correlation_id=req.correlation_id
                        )
                    await self._mark_payment_group_correlation_terminal(
                        command_id=cmd.id, now_utc=now_utc
                    )
                failed_count += 1
                continue

            outcome = dispatch_res.unwrap()
            dispatched_at = max(now_utc, outcome.dispatched_at_utc)
            # Once dispatched to HES, pre-dispatch payment_cleared group correlation is complete.
            await self._mark_payment_group_correlation_terminal(
                command_id=cmd.id, now_utc=dispatched_at
            )

            if outcome.dispatch_mode is HesDispatchMode.SYNC_TERMINAL:
                term_status = outcome.terminal_status or DeviceCommandStatus.FAILED
                term_reason = outcome.outcome_reason_code or (
                    DisconnectReasonCode.HES_DISCONNECTED
                    if term_status is DeviceCommandStatus.SUCCEEDED
                    else DisconnectReasonCode.FAILED_COMM_ERROR
                )
                term_res = cmd.mark_terminal(
                    status=term_status,
                    reason_code=term_reason,
                    detail=outcome.outcome_detail or "HES completed synchronous command.",
                    completed_at_utc=dispatched_at,
                    dispatched_at_utc=dispatched_at,
                    hes_vendor=outcome.hes_vendor,
                    hes_connection_id=outcome.hes_connection_id,
                    hes_transport=outcome.hes_transport,
                    hes_device_id=hes_device_id,
                    hes_command_id=outcome.hes_command_id,
                    hes_dispatch_mode=HesDispatchMode.SYNC_TERMINAL,
                    hes_delivery_ledger_id=outcome.delivery_ledger_id,
                )
                if term_res.is_err:
                    raise_temporal_for_domain_error(term_res.unwrap_err())
                saved = await self._command_repo.save_commands((term_res.unwrap(),))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                persisted_cmd = saved.unwrap()[0] if saved.unwrap() else term_res.unwrap()
                delivered_cmd = await self._deliver_streaming_result(
                    batch=batch, cmd=persisted_cmd, correlation_id=req.correlation_id
                )
                await self._record_command_trace_links(
                    trace_id=trace_id,
                    commands=(delivered_cmd,),
                    now_utc=dispatched_at,
                    delivery_status_override=DeliveryStatus.DELIVERED.value,
                )
                if term_status is DeviceCommandStatus.SUCCEEDED:
                    sync_terminal_count += 1
                else:
                    failed_count += 1
            else:
                async_res = cmd.mark_dispatched_async(
                    hes_vendor=outcome.hes_vendor,
                    hes_connection_id=outcome.hes_connection_id,
                    hes_transport=outcome.hes_transport,
                    hes_device_id=hes_device_id,
                    hes_command_id=outcome.hes_command_id,
                    hes_delivery_ledger_id=outcome.delivery_ledger_id,
                    dispatched_at_utc=dispatched_at,
                )
                if async_res.is_err:
                    raise_temporal_for_domain_error(async_res.unwrap_err())
                async_cmd = async_res.unwrap()
                saved = await self._command_repo.save_commands((async_cmd,))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                await self._register_async_hes_workflow_link(
                    batch=batch,
                    cmd=async_cmd,
                    hes_vendor=outcome.hes_vendor,
                    hes_command_id=outcome.hes_command_id,
                    hes_connection_id=outcome.hes_connection_id,
                    now_utc=dispatched_at,
                )
                await self._record_command_trace_links(
                    trace_id=trace_id,
                    commands=(async_cmd,),
                    now_utc=dispatched_at,
                    delivery_status_override=DeliveryStatus.IN_FLIGHT.value,
                )
                async_dispatched_count += 1

        return DispatchHesChunkResultDto(
            sync_terminal_count=sync_terminal_count,
            async_dispatched_count=async_dispatched_count,
            failed_count=failed_count,
            processed_count=processed_count,
            has_more=has_more,
        )

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_PROCESS_PAYMENT_SIGNALS)
    async def process_payment_signals(
        self, req: ProcessPaymentSignalsRequestDto
    ) -> ProcessPaymentSignalsResultDto:
        """Process pre-dispatch CIS payment-cleared signals while waiting for regulatory window."""
        batch = await self._load_batch_or_raise(
            req.batch_id, remediation_hint="Verify batch exists before processing payment signals."
        )
        now_utc = _ensure_utc(req.now_utc, fallback_clock=self._clock)
        processed = 0
        cached_all: list[DeviceCommand] | None = None

        for idx, pay_sig in enumerate(req.payment_signals):
            _heartbeat(("payment_signal", idx))
            payload: JsonDict = {}
            if pay_sig.raw_event_id.strip() or pay_sig.bronze_uri:
                loaded = await self._load_raw_event_with_payload(
                    raw_event_id=pay_sig.raw_event_id, bronze_uri=pay_sig.bronze_uri
                )
                if loaded.is_err:
                    raise_temporal_for_domain_error(loaded.unwrap_err())
                _, payload = loaded.unwrap()

            clean_acct = (
                _clean_str(pay_sig.account_number)
                or _clean_str(payload.get("account_number"))
                or _clean_str(pay_sig.correlation_key)
            )
            clean_serial = _clean_str(pay_sig.meter_serial) or _clean_str(
                payload.get("meter_serial")
            )
            pay_ref = _clean_str(pay_sig.payment_reference) or _clean_str(
                payload.get("payment_reference")
            )
            detail = (
                f"Skipped: payment cleared mid-wait (ref={pay_ref})."
                if pay_ref
                else "Skipped: payment cleared prior to HES disconnect dispatch."
            )

            candidates: list[DeviceCommand] = []
            if clean_acct:
                candidates.extend(
                    await self._command_repo.list_commands_by_batch_and_accounts(
                        batch.id, (clean_acct,)
                    )
                )
            if clean_serial and not candidates:
                if cached_all is None:
                    cached_all = await self._load_all_batch_commands(batch.id)
                candidates.extend(
                    c
                    for c in cached_all
                    if c.meter_serial == clean_serial
                    and c.status
                    in (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW)
                )

            seen_ids: set[str] = set()
            for cmd in candidates:
                if cmd.id in seen_ids or cmd.status not in (
                    DeviceCommandStatus.PENDING,
                    DeviceCommandStatus.WAITING_WINDOW,
                ):
                    continue
                seen_ids.add(cmd.id)
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.SKIPPED,
                    reason_code=DisconnectReasonCode.SKIPPED_PAYMENT_RECEIVED,
                    detail=detail,
                    completed_at_utc=now_utc,
                )
                if term_res.is_err:
                    continue
                saved = await self._command_repo.save_commands((term_res.unwrap(),))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                await self._mark_payment_group_correlation_terminal(
                    command_id=cmd.id, now_utc=now_utc
                )
                if saved.unwrap():
                    await self._deliver_streaming_result(
                        batch=batch, cmd=saved.unwrap()[0], correlation_id=req.correlation_id
                    )
                    processed += 1
            await self._mark_raw_event_normalized(pay_sig.raw_event_id, now_utc)
        return ProcessPaymentSignalsResultDto(processed_payment_signals=processed)

    @activity_tier(WorkflowTaskQueue.DEFAULT)
    @activity.defn(name=ACTIVITY_FINALIZE_DISCONNECT_BATCH)
    async def finalize_disconnect_batch(
        self, req: FinalizeDisconnectBatchRequestDto
    ) -> FinalizeDisconnectBatchResultDto:
        """Finalize batch when all commands are terminal (or cancel/expire remaining commands)."""
        batch = await self._load_batch_or_raise(
            req.batch_id, remediation_hint="Verify batch exists before finalization."
        )
        now_utc = _ensure_utc(req.now_utc, fallback_clock=self._clock)
        effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
        policy = await self._policy_repo.get_policy(effective_policy_key)
        cancel_hes_on_expiry = policy.cancel_hes_on_expiry if policy is not None else True

        is_cancelled = req.finalization_reason is FinalizationReason.CANCELLED
        is_expired_before_window = (
            req.finalization_reason is FinalizationReason.EXPIRED_BEFORE_WINDOW
        )
        force_close = req.finalization_reason is not FinalizationReason.DISPATCH_COMPLETED

        if force_close:
            if is_cancelled and self._workflow_link_repo is not None and batch.temporal_workflow_id:
                cancel_links = await self._workflow_link_repo.cancel_waiting_links_by_parent(
                    parent_workflow_id=batch.temporal_workflow_id, now_utc=now_utc
                )
                if cancel_links.is_err:
                    logger.error(
                        "disconnect_cancel_waiting_links_failed",
                        batch_id=batch.id,
                        error_code=cancel_links.unwrap_err().code,
                    )

            commands = await self._load_all_batch_commands(batch.id)
            to_persist: list[DeviceCommand] = []
            for idx, cmd in enumerate(commands):
                if idx % 50 == 0:
                    _heartbeat(("finalize", idx))
                if cmd.is_terminal:
                    continue
                completed_at = (
                    max(now_utc, cmd.dispatched_at_utc) if cmd.dispatched_at_utc else now_utc
                )
                if is_cancelled:
                    if cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC and cmd.hes_command_id:
                        _heartbeat(("finalize_hes_cancel", idx, cmd.id))
                        await self._best_effort_hes_cancel(
                            batch_id=batch.id,
                            cmd=cmd,
                            reason=req.cancel_reason or "Cancelled by operator",
                            correlation_id=req.correlation_id,
                        )
                    term_res = cmd.mark_terminal(
                        status=DeviceCommandStatus.CANCELLED,
                        reason_code=DisconnectReasonCode.CANCELLED_BY_OPERATOR,
                        detail=req.cancel_reason or "Cancelled by operator.",
                        completed_at_utc=completed_at,
                    )
                elif is_expired_before_window:
                    term_res = cmd.mark_terminal(
                        status=DeviceCommandStatus.EXPIRED,
                        reason_code=DisconnectReasonCode.EXPIRED_BEFORE_WINDOW,
                        detail="Command expired before regulatory disconnect window opened.",
                        completed_at_utc=completed_at,
                    )
                else:
                    if (
                        cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC
                        and cancel_hes_on_expiry
                        and cmd.hes_command_id
                    ):
                        _heartbeat(("finalize_hes_cancel", idx, cmd.id))
                        await self._best_effort_hes_cancel(
                            batch_id=batch.id,
                            cmd=cmd,
                            reason="Command TTL expired while awaiting HES confirmation",
                            correlation_id=req.correlation_id,
                        )
                    term_res = cmd.mark_terminal(
                        status=DeviceCommandStatus.EXPIRED,
                        reason_code=DisconnectReasonCode.EXPIRED_AWAITING_HES,
                        detail="Command TTL expired before HES returned a terminal outcome.",
                        completed_at_utc=completed_at,
                    )
                if term_res.is_ok:
                    to_persist.append(term_res.unwrap())
                    if len(to_persist) >= _FINALIZE_FLUSH_CHUNK_SIZE:
                        save_c = await self._command_repo.save_commands(to_persist)
                        if save_c.is_err:
                            raise_temporal_for_domain_error(save_c.unwrap_err())
                        for closed_cmd in to_persist:
                            await self._mark_payment_group_correlation_terminal(
                                command_id=closed_cmd.id, now_utc=now_utc
                            )
                        to_persist.clear()
            if to_persist:
                save_c = await self._command_repo.save_commands(to_persist)
                if save_c.is_err:
                    raise_temporal_for_domain_error(save_c.unwrap_err())
                for closed_cmd in to_persist:
                    await self._mark_payment_group_correlation_terminal(
                        command_id=closed_cmd.id, now_utc=now_utc
                    )

        # Atomic SELECT FOR UPDATE check — only finalize if 0 non-terminal commands remain.
        fin_res = await self._command_repo.try_finalize_batch_if_all_terminal(
            batch_id=batch.id, now_utc=now_utc, cancelled=is_cancelled
        )
        if fin_res.is_err:
            raise_temporal_for_domain_error(fin_res.unwrap_err())
        newly_finalized = fin_res.unwrap()

        await self._mark_raw_event_normalized(batch.raw_event_id, now_utc)

        if newly_finalized is not None:
            cb_ok, cb_ledger = await self._sweep_and_deliver_final_results(
                batch=newly_finalized,
                correlation_id=req.correlation_id,
            )
            return FinalizeDisconnectBatchResultDto(
                batch_id=newly_finalized.id,
                external_batch_id=newly_finalized.external_batch_id,
                status=newly_finalized.status.value,
                total_count=newly_finalized.total_count,
                succeeded_count=newly_finalized.succeeded_count,
                failed_count=newly_finalized.failed_count,
                skipped_count=newly_finalized.skipped_count,
                blocked_count=newly_finalized.blocked_count,
                expired_count=newly_finalized.expired_count,
                cancelled_count=newly_finalized.cancelled_count,
                awaiting_hes_count=0,
                result_delivered=cb_ok,
                result_delivery_ledger_id=cb_ledger,
            )

        counts = await self._command_repo.count_commands_by_status(batch.id)
        awaiting = counts.get(DeviceCommandStatus.DISPATCHED_ASYNC, 0)
        refreshed = await self._command_repo.get_batch_by_id(batch.id) or batch
        cb_ok = False
        cb_ledger = None
        if refreshed.is_terminal:
            # Activity retry after prior attempt persisted terminal batch but crashed before MDM ack;
            # delivery_ledger idempotency key guarantees exact-once delivery.
            cb_ok, cb_ledger = await self._sweep_and_deliver_final_results(
                batch=refreshed,
                correlation_id=req.correlation_id,
            )
        return FinalizeDisconnectBatchResultDto(
            batch_id=refreshed.id,
            external_batch_id=refreshed.external_batch_id,
            status=(
                DisconnectWorkflowOutcomeStatus.AWAITING_HES_RESPONSES.value
                if awaiting > 0 and not refreshed.is_terminal
                else refreshed.status.value
            ),
            total_count=refreshed.total_count,
            succeeded_count=counts.get(DeviceCommandStatus.SUCCEEDED, 0),
            failed_count=counts.get(DeviceCommandStatus.FAILED, 0),
            skipped_count=counts.get(DeviceCommandStatus.SKIPPED, 0),
            blocked_count=counts.get(DeviceCommandStatus.BLOCKED, 0),
            expired_count=counts.get(DeviceCommandStatus.EXPIRED, 0),
            cancelled_count=counts.get(DeviceCommandStatus.CANCELLED, 0),
            awaiting_hes_count=awaiting,
            result_delivered=cb_ok,
            result_delivery_ledger_id=cb_ledger,
        )

    # --- Step 2 Inbound Response Handler (Webhook + Kafka + API via Root-1 Ingress) ---

    def build_inbound_binding(self) -> InboundBindingConfig:
        """Build the single Root-1 InboundBindingConfig reused across Webhook, Kafka, and API."""
        return InboundBindingConfig(
            handler_key=REMOTE_DISCONNECT_INBOUND_HANDLER_KEY,
            module_name=ENERGY_MODULE_NAME,
            event_type=REMOTE_DISCONNECT_INBOUND_EVENT_TYPE,
            extract_correlation_key=extract_disconnect_correlation_key,
            extract_vendor=extract_disconnect_vendor,
            process_batch=self.process_inbound_batch,
            workflow_type_resolver=lambda _msg: WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
            require_correlation_match=True,
            orphan_quarantine_code=_ORPHAN_DISCONNECT_RESPONSE_CODE,
            orphan_remediation_hint=(
                "No pending RemoteDisconnectWorkflow WorkflowLink matched this HES response. "
                "Verify hes_command_id / command_id and vendor scope."
            ),
        )

    async def process_inbound_batch(
        self, messages: Sequence[InboundMessage]
    ) -> tuple[InboundOutcome, ...]:
        """Process inbound HES disconnect responses in bulk (zero N+1) and finalize completed batches."""
        if not messages:
            return ()
        now_utc = self._clock().astimezone(UTC)

        cmd_ids: list[str] = []
        hes_keys: list[tuple[str, str]] = []
        for msg in messages:
            payload = msg.payload
            cid = _clean_str(payload.get("command_id"))
            if cid:
                cmd_ids.append(cid)
            if msg.matched_link is not None:
                if msg.matched_link.secondary_key:
                    cmd_ids.append(msg.matched_link.secondary_key)
                parsed_vk = _parse_vendor_key(msg.matched_link.correlation_key)
                if parsed_vk is not None:
                    hes_keys.append(parsed_vk)
            hv = _clean_str(payload.get("hes_vendor")) or (
                msg.source_system.strip()
                if msg.source_system and msg.source_system.strip()
                else None
            )
            hc = _clean_str(payload.get("hes_command_id"))
            if hv and hc:
                hes_keys.append((hv.lower(), hc))

        (
            by_id,
            by_hes,
            batches_by_id,
        ) = await self._command_repo.get_commands_and_batches_by_lookup_keys(
            command_ids=cmd_ids, hes_keys=hes_keys
        )

        outcomes: list[InboundOutcome] = []
        touched_batches: dict[str, tuple[DeviceCommandBatch, str, list[int]]] = {}

        for msg_idx, msg in enumerate(messages):
            payload = msg.payload
            target_cmd: DeviceCommand | None = None
            cid = _clean_str(payload.get("command_id"))
            if cid and cid in by_id:
                target_cmd = by_id[cid]
            if (
                target_cmd is None
                and msg.matched_link is not None
                and msg.matched_link.secondary_key
            ):
                target_cmd = by_id.get(msg.matched_link.secondary_key)
            if target_cmd is None:
                hv = _clean_str(payload.get("hes_vendor")) or (
                    msg.source_system.strip()
                    if msg.source_system and msg.source_system.strip()
                    else None
                )
                hc = _clean_str(payload.get("hes_command_id"))
                if hv and hc:
                    target_cmd = by_hes.get((hv.lower(), hc))
            if target_cmd is None and msg.matched_link is not None:
                parsed_vk = _parse_vendor_key(msg.matched_link.correlation_key)
                if parsed_vk is not None:
                    target_cmd = by_hes.get(parsed_vk)

            batch = batches_by_id.get(target_cmd.batch_id) if target_cmd is not None else None
            if target_cmd is None or batch is None:
                qcode = (
                    RemoteDisconnectInboundOutcome.COMMAND_NOT_FOUND.value
                    if target_cmd is None
                    else RemoteDisconnectInboundOutcome.BATCH_NOT_FOUND.value
                )
                outcomes.append(
                    InboundOutcome(
                        disposition=InboundDisposition.QUARANTINED,
                        quarantine_code=qcode,
                        remediation_hint=(
                            "No matching DeviceCommand/Batch found for inbound HES response."
                        ),
                    )
                )
                continue

            corr_id = msg.trace_id
            if target_cmd.is_terminal:
                if (
                    batch.response_mode is CommandResponseMode.STREAMING
                    and target_cmd.mdm_callback_delivery_id is None
                    and target_cmd.status
                    not in (DeviceCommandStatus.EXPIRED, DeviceCommandStatus.CANCELLED)
                ):
                    try:
                        delivered = await self._deliver_streaming_result(
                            batch=batch, cmd=target_cmd, correlation_id=corr_id
                        )
                    except ApplicationError as exc:
                        if not exc.non_retryable:
                            outcomes.append(
                                InboundOutcome(
                                    disposition=InboundDisposition.RETRYABLE_ERROR,
                                    remediation_hint=str(exc),
                                )
                            )
                            continue
                        logger.error(
                            "disconnect_inbound_streaming_result_non_retryable",
                            batch_id=batch.id,
                            command_id=target_cmd.id,
                            error=str(exc),
                        )
                        delivered = target_cmd
                    by_id[delivered.id] = delivered
                else:
                    late_payload: JsonDict = dict(payload)
                    late_payload.setdefault("received_at_utc", now_utc.isoformat())
                    audited = target_cmd.record_late_response(late_payload)
                    save_res = await self._command_repo.save_commands((audited,))
                    if save_res.is_err:
                        outcomes.append(
                            InboundOutcome(
                                disposition=InboundDisposition.RETRYABLE_ERROR,
                                remediation_hint=save_res.unwrap_err().message,
                            )
                        )
                        continue
                    by_id[audited.id] = audited
                outcomes.append(
                    InboundOutcome(
                        disposition=InboundDisposition.PROCESSED,
                        workflow_type_for_index=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
                        terminal_link_status=WorkflowLinkStatus.COMPLETED,
                        correlation_id_for_audit=batch.external_batch_id,
                    )
                )
                continue

            term_status, reason_code, detail = parse_hes_response_payload(payload)
            completed_at = (
                max(now_utc, target_cmd.dispatched_at_utc)
                if target_cmd.dispatched_at_utc is not None
                else now_utc
            )
            term_res = target_cmd.mark_terminal(
                status=term_status,
                reason_code=reason_code,
                detail=detail,
                completed_at_utc=completed_at,
            )
            if term_res.is_err:
                outcomes.append(
                    InboundOutcome(
                        disposition=InboundDisposition.QUARANTINED,
                        quarantine_code="INVALID_COMMAND_TRANSITION",
                        remediation_hint=term_res.unwrap_err().message,
                    )
                )
                continue

            term_cmd = term_res.unwrap()
            save_res = await self._command_repo.save_commands((term_cmd,))
            if save_res.is_err:
                outcomes.append(
                    InboundOutcome(
                        disposition=InboundDisposition.RETRYABLE_ERROR,
                        remediation_hint=save_res.unwrap_err().message,
                    )
                )
                continue
            persisted = save_res.unwrap()[0] if save_res.unwrap() else term_cmd
            try:
                delivered = await self._deliver_streaming_result(
                    batch=batch, cmd=persisted, correlation_id=corr_id
                )
            except ApplicationError as exc:
                if not exc.non_retryable:
                    outcomes.append(
                        InboundOutcome(
                            disposition=InboundDisposition.RETRYABLE_ERROR,
                            remediation_hint=str(exc),
                        )
                    )
                    continue
                logger.error(
                    "disconnect_inbound_streaming_callback_non_retryable",
                    batch_id=batch.id,
                    command_id=persisted.id,
                    error=str(exc),
                )
                delivered = persisted
            by_id[delivered.id] = delivered
            existing_touch = touched_batches.get(batch.id)
            if existing_touch is None:
                touched_batches[batch.id] = (batch, corr_id, [msg_idx])
            else:
                existing_touch[2].append(msg_idx)

            record_links: list[TraceRecordLink] = []
            root_trace = (
                msg.matched_link.root_trace_id
                if msg.matched_link is not None and msg.matched_link.root_trace_id
                else batch.trace_id
            )
            if root_trace and root_trace.strip():
                record_links.append(
                    TraceRecordLink.create(
                        trace_id=root_trace.strip(),
                        entity_key=EnergyEntity.DEVICE_COMMAND.explorer_key,
                        record_id=delivered.id,
                        display_key=delivered.external_command_id,
                        secondary_key=delivered.meter_serial,
                        summary=reason_code.value,
                        status=delivered.status.value,
                        delivery_status=DeliveryStatus.DELIVERED.value,
                        created_at_utc=now_utc,
                    )
                )
            link_status = (
                WorkflowLinkStatus.COMPLETED
                if term_status is DeviceCommandStatus.SUCCEEDED
                else WorkflowLinkStatus.FAILED
            )
            outcomes.append(
                InboundOutcome(
                    disposition=InboundDisposition.PROCESSED,
                    workflow_type_for_index=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
                    record_links=tuple(record_links),
                    terminal_link_status=link_status,
                    correlation_id_for_audit=batch.external_batch_id,
                )
            )

        # Atomic batch finalization: only the winning worker sends final MDM result.
        # On failure, mark ONLY that batch's messages as RETRYABLE_ERROR (preserving other batches).
        for batch_id, (_batch, corr_id, msg_indices) in touched_batches.items():
            fin_res = await self._command_repo.try_finalize_batch_if_all_terminal(
                batch_id=batch_id, now_utc=now_utc
            )
            if fin_res.is_err:
                retry_out = InboundOutcome(
                    disposition=InboundDisposition.RETRYABLE_ERROR,
                    remediation_hint=fin_res.unwrap_err().message,
                )
                for m_idx in msg_indices:
                    outcomes[m_idx] = retry_out
                continue
            finalized = fin_res.unwrap()
            if finalized is not None:
                try:
                    await self._sweep_and_deliver_final_results(
                        batch=finalized, correlation_id=corr_id
                    )
                except ApplicationError as exc:
                    if not exc.non_retryable:
                        retry_out = InboundOutcome(
                            disposition=InboundDisposition.RETRYABLE_ERROR,
                            remediation_hint=str(exc),
                        )
                        for m_idx in msg_indices:
                            outcomes[m_idx] = retry_out
                    else:
                        logger.error(
                            "disconnect_inbound_final_result_non_retryable",
                            batch_id=finalized.id,
                            error=str(exc),
                        )

        return tuple(outcomes)

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_PROCESS_DISCONNECT_RESPONSE)
    async def process_inbound_response(
        self, payload: ProcessDisconnectResponseInput
    ) -> ProcessDisconnectResponseOutcomeDto:
        """Run one inbound claim-check envelope via Root-1 Platform Ingress."""
        req = payload.request
        claim_res = await run_single_inbound_claim_check(
            claim=InboundClaimCheckInput(
                handler_key=REMOTE_DISCONNECT_INBOUND_HANDLER_KEY,
                raw_event_id=req.raw_event_id,
                trace_id=req.trace_id,
                endpoint_slug=req.endpoint_slug,
                event_name=req.event_name,
                correlation_id=req.correlation_id,
                bronze_uri=req.bronze_uri,
                connection_id=req.connection_id,
                transport=InboundTransport.WEBHOOK.value,
            ),
            binding=self.build_inbound_binding(),
            raw_event_repo=self._raw_event_repo,
            object_storage=self._object_storage,
            connection_repo=self._ctx.connection_repo if self._ctx is not None else None,
            delivery_ledger_repo=self._ctx.delivery_ledger_repo if self._ctx is not None else None,
            workflow_link_repo=self._workflow_link_repo,
            workflow_index_repo=self._ctx.workflow_index_repo if self._ctx is not None else None,
            stream_audit_tap=self._ctx.stream_audit_tap if self._ctx is not None else None,
            trace_record_link_repo=self._trace_record_link_repo,
            clock=self._clock,
            child_workflow_id_override=payload.child_workflow_id,
            child_workflow_type_override=payload.child_workflow_type,
        )
        if claim_res.is_err:
            err = claim_res.unwrap_err()
            if err.category is ErrorCategory.VALIDATION:
                return ProcessDisconnectResponseOutcomeDto(
                    outcome=RemoteDisconnectInboundOutcome.INVALID_PAYLOAD.value
                )
            raise_temporal_for_domain_error(err)
        single = claim_res.unwrap()
        outcome = single.outcome
        if outcome.disposition is InboundDisposition.DUPLICATE:
            return ProcessDisconnectResponseOutcomeDto(
                outcome=RemoteDisconnectInboundOutcome.DUPLICATE_IGNORED.value,
                parent_workflow_id=single.parent_workflow_id,
            )
        if outcome.disposition is InboundDisposition.LATE:
            return ProcessDisconnectResponseOutcomeDto(
                outcome=RemoteDisconnectInboundOutcome.LATE_SUPPRESSED.value,
                parent_workflow_id=single.parent_workflow_id,
            )
        if outcome.disposition is InboundDisposition.QUARANTINED:
            qcode = outcome.quarantine_code
            mapped = (
                RemoteDisconnectInboundOutcome.NOT_FOUND.value
                if qcode == _ORPHAN_DISCONNECT_RESPONSE_CODE
                else (qcode or RemoteDisconnectInboundOutcome.NOT_FOUND.value)
            )
            return ProcessDisconnectResponseOutcomeDto(
                outcome=mapped, parent_workflow_id=single.parent_workflow_id
            )
        return ProcessDisconnectResponseOutcomeDto(
            outcome=RemoteDisconnectInboundOutcome.SUCCESS.value,
            parent_workflow_id=single.parent_workflow_id,
        )

    async def expire_overdue_links(
        self,
        *,
        expired_links: Sequence[WorkflowLink],
        now_utc: datetime,
    ) -> int:
        """Expire overdue async HES disconnect commands, issue best-effort HES cancel, and finalize."""
        if not expired_links:
            return 0
        cmd_ids = [lnk.secondary_key for lnk in expired_links if lnk.secondary_key]
        hes_keys = [
            vk
            for lnk in expired_links
            if (vk := _parse_vendor_key(lnk.correlation_key)) is not None
        ]
        (
            by_id,
            by_hes,
            batches_by_id,
        ) = await self._command_repo.get_commands_and_batches_by_lookup_keys(
            command_ids=cmd_ids, hes_keys=hes_keys
        )

        policy_cache: dict[str, DisconnectPolicy | None] = {}
        touched_batches: dict[str, tuple[DeviceCommandBatch, str]] = {}
        expired_count = 0

        for lnk in expired_links:
            cmd: DeviceCommand | None = by_id.get(lnk.secondary_key) if lnk.secondary_key else None
            if cmd is None:
                vk = _parse_vendor_key(lnk.correlation_key)
                if vk is not None:
                    cmd = by_hes.get(vk)
            if cmd is None or cmd.is_terminal:
                continue
            batch = batches_by_id.get(cmd.batch_id)
            if batch is None:
                continue

            pkey = batch.policy_key.strip().lower()
            if pkey not in policy_cache:
                policy_cache[pkey] = await self._policy_repo.get_policy(pkey)
            policy = policy_cache[pkey]
            cancel_hes = policy.cancel_hes_on_expiry if policy is not None else True
            corr_id = batch.trace_id or lnk.root_trace_id or batch.external_batch_id

            if (
                cmd.status is DeviceCommandStatus.DISPATCHED_ASYNC
                and cancel_hes
                and cmd.hes_command_id
            ):
                await self._best_effort_hes_cancel(
                    batch_id=batch.id,
                    cmd=cmd,
                    reason="Command TTL expired while awaiting HES confirmation",
                    correlation_id=corr_id,
                )

            completed_at = max(now_utc, cmd.dispatched_at_utc) if cmd.dispatched_at_utc else now_utc
            term_res = cmd.mark_terminal(
                status=DeviceCommandStatus.EXPIRED,
                reason_code=DisconnectReasonCode.EXPIRED_AWAITING_HES,
                detail="Command TTL expired before HES returned a terminal outcome.",
                completed_at_utc=completed_at,
            )
            if term_res.is_err:
                continue
            save_res = await self._command_repo.save_commands((term_res.unwrap(),))
            if save_res.is_err:
                logger.error(
                    "disconnect_expiry_command_save_failed",
                    batch_id=batch.id,
                    command_id=cmd.id,
                    error_code=save_res.unwrap_err().code,
                )
                continue
            persisted = save_res.unwrap()[0] if save_res.unwrap() else term_res.unwrap()
            delivered = await self._deliver_streaming_result(
                batch=batch, cmd=persisted, correlation_id=corr_id
            )
            await self._record_command_trace_links(
                trace_id=lnk.root_trace_id or batch.trace_id,
                commands=(delivered,),
                now_utc=now_utc,
            )
            touched_batches[batch.id] = (batch, corr_id)
            expired_count += 1

        for batch_id, (_batch, corr_id) in touched_batches.items():
            fin_res = await self._command_repo.try_finalize_batch_if_all_terminal(
                batch_id=batch_id, now_utc=now_utc
            )
            if fin_res.is_err:
                fin_err = fin_res.unwrap_err()
                logger.error(
                    "disconnect_expiry_batch_finalize_failed",
                    batch_id=batch_id,
                    error_code=fin_err.code,
                    error=fin_err.message,
                )
                continue
            finalized = fin_res.unwrap()
            if finalized is not None:
                await self._sweep_and_deliver_final_results(batch=finalized, correlation_id=corr_id)
        return expired_count


# ---------------------------------------------------------------------------
# Platform CorrelationExpirySpec Handler (Overdue HES Disconnect Links)
# ---------------------------------------------------------------------------


async def handle_expired_disconnect_links(
    *,
    activities: RemoteDisconnectActivities,
    expired_links: Sequence[WorkflowLink],
    now_utc: datetime,
) -> int:
    """Expire overdue async HES disconnect commands, issue best-effort HES cancel, and finalize."""
    return await activities.expire_overdue_links(expired_links=expired_links, now_utc=now_utc)


__all__ = [
    "HesCommandCancelResult",
    "HesCommandDispatchResult",
    "MdmResultEventKind",
    "RemoteDisconnectActivities",
    "cancel_hes_device_command",
    "deliver_mdm_command_result",
    "dispatch_hes_device_command",
    "extract_disconnect_correlation_key",
    "extract_disconnect_vendor",
    "fetch_cis_billing_snapshots",
    "handle_expired_disconnect_links",
    "parse_hes_response_payload",
]

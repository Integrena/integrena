"""Step 1 (Send to HES) execution, planning, wire dispatch & shared helpers for Remote Disconnection."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import NoReturn, Protocol
from zoneinfo import ZoneInfo

import structlog

from audit import RawEventAuditRepositoryPort, load_raw_event_json_payload
from calendars import CalendarRepositoryPort
from calendars.domain import BLACKOUT_CALENDAR_KINDS
from connections import ConnectionProtocol
from connectors.runtime.command_contracts import (
    CommandRouterPort,
    WireCommandCancelRequest,
    WireCommandDispatchRequest,
)
from connectors.runtime.rest_query import BatchKeyLookupClientPort
from connectors.runtime.result_delivery import ResultDeliveryTransportPort
from correlation import (
    AsyncLinkSpec,
    CorrelationRepositoryPort,
    WorkflowCorrelation,
    WorkflowLinkRepositoryPort,
    format_scoped_correlation_key,
    register_waiting_links,
)
from delivery_ledger import DeliveryStatus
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
from energy.use_cases.remote_disconnection.workflow import (
    DEFAULT_HES_DISPATCH_CHUNK_SIZE,
    SIGNAL_PAYMENT_CLEARED,
    WORKFLOW_REMOTE_DISCONNECT,
    WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
    DispatchHesChunkRequestDto,
    DispatchHesChunkResultDto,
    EvaluateBatchWindowRequestDto,
    EvaluateBatchWindowResultDto,
    HesDispatchGroupDto,
    InitializeBatchRequestDto,
    InitializeBatchResultDto,
    PlanDispatchRequestDto,
    PlanDispatchResultDto,
)
from runtime.worker import RuntimeContext
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    RateLimitedError,
    Result,
    TransientError,
    ValidationError,
    optional_non_empty_str,
    parse_enum,
    parse_optional_iso_utc,
)
from storage.ports import ObjectStoragePort
from strace import (
    TraceRecordLink,
    TraceRecordLinkRepositoryPort,
    upsert_trace_record_links_best_effort,
)
from temporal import (
    raise_temporal_for_domain_error,
    raise_temporal_retryable_error,
    safe_heartbeat,
)

logger = structlog.get_logger(__name__)

BATCH_PAGE_SIZE = 5000
_DELIVERY_ALREADY_IN_FLIGHT_CODE = "DELIVERY_ALREADY_IN_FLIGHT"
_DELIVERY_STALE_IN_FLIGHT_CODE = "DELIVERY_STALE_IN_FLIGHT_REQUIRES_RECONCILIATION"
_DEFAULT_MDM_SOURCE_SYSTEM = "oracle_mdm"
_HES_CMD_IDEMPOTENCY_PREFIX = "hes_cmd"
_HES_CANCEL_IDEMPOTENCY_PREFIX = "hes_cancel"
_HES_CMD_ERROR_PREFIX = "HES_CMD"
_HES_CANCEL_ERROR_PREFIX = "HES_CANCEL"
_HES_TARGET_LABEL = "HES"
_HES_ACK_ID_FIELD = "hes_command_id"


class StreamingResultDeliverer(Protocol):
    """Callback protocol for streaming per-command results to MDM without circular imports."""

    def __call__(
        self,
        *,
        batch: DeviceCommandBatch,
        cmd: DeviceCommand,
        correlation_id: str,
    ) -> Awaitable[DeviceCommand]: ...


@dataclass(frozen=True)
class DisconnectActivityDeps:
    """Shared injected dependencies used by Step 1 dispatch and Step 2 response handlers."""

    ctx: RuntimeContext | None
    policy_repo: DisconnectPolicyRepositoryPort
    calendar_repo: CalendarRepositoryPort
    command_repo: DeviceCommandRepositoryPort
    raw_event_repo: RawEventAuditRepositoryPort
    object_storage: ObjectStoragePort
    meter_asset_repo: MeterAssetRepositoryPort
    meter_hes_binding_repo: MeterHesBindingRepositoryPort
    service_point_repo: ServicePointRepositoryPort
    consumer_repo: ConsumerRepositoryPort
    meter_event_repo: MeterEventRepositoryPort
    hes_command_transport: CommandRouterPort
    cis_billing_client: BatchKeyLookupClientPort
    mdm_result_transport: ResultDeliveryTransportPort
    correlation_repo: CorrelationRepositoryPort | None
    workflow_link_repo: WorkflowLinkRepositoryPort | None
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None
    clock: Callable[[], datetime]


# ---------------------------------------------------------------------------
# Pure Parsing, Heartbeat & Retry Helpers
# ---------------------------------------------------------------------------


def const_clock(ts: datetime) -> Callable[[], datetime]:
    return lambda: ts


def ensure_utc(value: datetime | str | None, *, fallback_clock: Callable[[], datetime]) -> datetime:
    if value is None:
        return fallback_clock().astimezone(UTC)
    if isinstance(value, str):
        parsed = parse_optional_iso_utc(value)
        return parsed if parsed is not None else fallback_clock().astimezone(UTC)
    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def is_retryable_delivery_error(err: DomainError) -> bool:
    return (
        isinstance(err, (TransientError, RateLimitedError))
        or bool(err.retryable)
        or err.code == _DELIVERY_ALREADY_IN_FLIGHT_CODE
    )


def raise_for_retryable_delivery_error(err: DomainError) -> NoReturn:
    if err.code == _DELIVERY_ALREADY_IN_FLIGHT_CODE:
        raise_temporal_retryable_error(code=err.code, message=err.message)
    raise_temporal_for_domain_error(err)


def _require_aware_utc(dt: datetime, name: str) -> None:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware UTC")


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
            safe_heartbeat(("init", idx))
        if not isinstance(item, dict):
            raise_temporal_for_domain_error(
                ValidationError(
                    code="INVALID_COMMAND_ITEM",
                    message=f"Command item at index {idx} must be a JSON object.",
                    remediation_hint="Ensure every command item has meter_serial.",
                )
            )
        meter_serial = optional_non_empty_str(item.get("meter_serial"))
        if not meter_serial:
            raise_temporal_for_domain_error(
                ValidationError(
                    code="MISSING_METER_SERIAL",
                    message=f"Command item at index {idx} is missing non-empty 'meter_serial'.",
                    remediation_hint="Include 'meter_serial' on every command entry.",
                )
            )
        ext_cmd_id = (
            optional_non_empty_str(item.get("external_command_id"))
            or optional_non_empty_str(item.get("command_id"))
            or f"{external_batch_id}:{idx}:{meter_serial}"
        )
        if ext_cmd_id in seen_ext_ids:
            ext_cmd_id = f"{ext_cmd_id}:{idx}"
        seen_ext_ids.add(ext_cmd_id)

        item_exp = parse_optional_iso_utc(item.get("expires_at_utc"))
        cmd_exp = (
            item_exp if (item_exp is not None and item_exp > now_utc) else default_expires_at_utc
        )
        cmd_res = DeviceCommand.create(
            batch_id=batch_id,
            external_command_id=ext_cmd_id,
            meter_serial=meter_serial,
            service_point_code=optional_non_empty_str(item.get("service_point_code")),
            account_number=optional_non_empty_str(item.get("account_number")),
            expires_at_utc=cmd_exp,
        )
        if cmd_res.is_err:
            raise_temporal_for_domain_error(cmd_res.unwrap_err())
        commands.append(cmd_res.unwrap())
    return commands


# ---------------------------------------------------------------------------
# Wire Dispatch & CIS Lookup Helpers
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# Shared Repository, Correlation & Trace Helpers
# ---------------------------------------------------------------------------


async def load_batch_or_raise(
    deps: DisconnectActivityDeps, batch_id: str, *, remediation_hint: str
) -> DeviceCommandBatch:
    batch = await deps.command_repo.get_batch_by_id(batch_id)
    if batch is None:
        raise_temporal_for_domain_error(
            NotFoundError(
                code="COMMAND_BATCH_NOT_FOUND",
                message=f"DeviceCommandBatch '{batch_id}' not found.",
                remediation_hint=remediation_hint,
            )
        )
    return batch


async def load_active_policy(deps: DisconnectActivityDeps, policy_key: str) -> DisconnectPolicy:
    clean_key = policy_key.strip().lower()
    existing = await deps.policy_repo.get_policy(clean_key)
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


async def load_all_batch_commands(
    deps: DisconnectActivityDeps, batch_id: str
) -> list[DeviceCommand]:
    collected: list[DeviceCommand] = []
    offset = 0
    while True:
        page = await deps.command_repo.list_commands_by_batch(
            batch_id, limit=BATCH_PAGE_SIZE, offset=offset
        )
        collected.extend(page)
        if len(page) < BATCH_PAGE_SIZE:
            break
        offset += len(page)
    return collected


async def register_payment_group_correlation(
    deps: DisconnectActivityDeps,
    *,
    batch: DeviceCommandBatch,
    cmd: DeviceCommand,
    now_utc: datetime,
) -> None:
    """Register pre-dispatch account_number group correlation for mid-window payment_cleared."""
    if deps.correlation_repo is None or not batch.temporal_workflow_id or not cmd.account_number:
        return
    corr_res = await deps.correlation_repo.register(
        WorkflowCorrelation.create(
            module_name=ENERGY_MODULE_NAME,
            correlation_key=cmd.id,
            group_key=cmd.account_number,
            workflow_id=batch.temporal_workflow_id,
            workflow_type=WORKFLOW_REMOTE_DISCONNECT,
            signal_name=SIGNAL_PAYMENT_CLEARED,
            expires_at_utc=cmd.expires_at_utc,
            clock=const_clock(now_utc),
        )
    )
    if corr_res.is_err:
        raise_temporal_for_domain_error(corr_res.unwrap_err())


async def mark_payment_group_correlation_terminal(
    deps: DisconnectActivityDeps, *, command_id: str, now_utc: datetime
) -> None:
    if deps.correlation_repo is None:
        return
    term_res = await deps.correlation_repo.mark_terminal(
        module_name=ENERGY_MODULE_NAME,
        correlation_key=command_id,
        updated_at_utc=now_utc,
    )
    if term_res.is_err:
        raise_temporal_for_domain_error(term_res.unwrap_err())


async def register_async_hes_workflow_link(
    deps: DisconnectActivityDeps,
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
    corr_key = (
        format_scoped_correlation_key(vendor, hes_command_id)
        or f"{vendor}:{hes_command_id.strip()}"
    )
    if deps.ctx is not None:
        reg_res = await deps.ctx.register_outbound_correlation(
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
    reg_res = await register_waiting_links(
        deps.workflow_link_repo,
        module_name=ENERGY_MODULE_NAME,
        root_workflow_id=batch.temporal_workflow_id,
        parent_workflow_id=batch.temporal_workflow_id,
        parent_workflow_type=WORKFLOW_REMOTE_DISCONNECT,
        child_workflow_type=WORKFLOW_REMOTE_DISCONNECT_RESPONSE,
        specs=(
            AsyncLinkSpec(
                correlation_key=corr_key,
                secondary_key=cmd.id,
                item_label=cmd.meter_serial,
                waiting_on_label=vendor,
                connection_id=hes_connection_id,
                vendor=vendor,
            ),
        ),
        root_trace_id=batch.trace_id,
        expires_at_utc=cmd.expires_at_utc,
        now_utc=now_utc,
    )
    if reg_res.is_err:
        raise_temporal_for_domain_error(reg_res.unwrap_err())


async def record_command_trace_links(
    deps: DisconnectActivityDeps,
    *,
    trace_id: str | None,
    commands: Sequence[DeviceCommand],
    now_utc: datetime,
    delivery_status_override: str | None = None,
) -> None:
    if not trace_id or not trace_id.strip() or not commands:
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
    await upsert_trace_record_links_best_effort(
        deps.trace_record_link_repo,
        links,
        log_event="disconnect_trace_record_links_upsert_failed",
        context={"trace_id": trace_id},
    )


async def best_effort_hes_cancel(
    deps: DisconnectActivityDeps,
    *,
    batch_id: str,
    cmd: DeviceCommand,
    reason: str,
    correlation_id: str,
) -> None:
    cancel_res = await cancel_hes_device_command(
        deps.hes_command_transport,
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


# ---------------------------------------------------------------------------
# Step 1 Execution Functions (Initialize -> Window -> Plan -> Dispatch)
# ---------------------------------------------------------------------------


async def initialize_disconnect_batch(
    deps: DisconnectActivityDeps, req: InitializeBatchRequestDto
) -> InitializeBatchResultDto:
    """Materialize a durable DeviceCommandBatch and per-meter DeviceCommands idempotently."""
    now_utc = ensure_utc(req.now_utc, fallback_clock=deps.clock)
    existing = await deps.command_repo.get_batch_by_workflow_id(req.workflow_id)
    if existing is not None:
        return InitializeBatchResultDto(
            batch_id=existing.id,
            external_batch_id=existing.external_batch_id,
            total_count=existing.total_count,
            expires_at_utc=existing.expires_at_utc.astimezone(UTC).isoformat(),
            policy_key=existing.policy_key,
            already_terminal=existing.is_terminal,
        )

    loaded_res = await load_raw_event_json_payload(
        deps.raw_event_repo,
        deps.object_storage,
        raw_event_id=req.raw_event_id,
        bronze_uri=req.bronze_uri,
    )
    if loaded_res.is_err:
        raise_temporal_for_domain_error(loaded_res.unwrap_err())
    raw_event, payload = loaded_res.unwrap()

    effective_policy_key = (
        optional_non_empty_str(payload.get("policy_key")) or req.policy_key
    ).lower()
    policy = await load_active_policy(deps, effective_policy_key)

    external_batch_id = (
        optional_non_empty_str(payload.get("batch_id"))
        or optional_non_empty_str(payload.get("external_batch_id"))
        or req.correlation_id.strip()
        or req.workflow_id
    )
    source_system = (
        optional_non_empty_str(payload.get("source_system"))
        or (
            raw_event.source_system.strip()
            if raw_event is not None and raw_event.source_system.strip()
            else None
        )
        or optional_non_empty_str(req.endpoint_slug)
        or _DEFAULT_MDM_SOURCE_SYSTEM
    ).lower()

    existing_by_ext = await deps.command_repo.get_batch_by_external_id(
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

    source_transport = parse_enum(
        payload.get("source_transport") or req.source_transport,
        ConnectionProtocol,
        ConnectionProtocol.WEBHOOK,
    )
    callback_transport = parse_enum(
        payload.get("callback_transport"),
        ConnectionProtocol,
        source_transport,
    )
    callback_target = (
        optional_non_empty_str(payload.get("callback_target"))
        or optional_non_empty_str(payload.get("callback_url"))
        or optional_non_empty_str(payload.get("callback_topic"))
    )
    parsed_expires = parse_optional_iso_utc(payload.get("expires_at_utc"))
    expires_at_utc = (
        parsed_expires
        if parsed_expires is not None and parsed_expires > now_utc
        else now_utc + timedelta(minutes=policy.default_command_ttl_minutes)
    )
    trace_id = (
        (raw_event.trace_id if raw_event is not None and raw_event.trace_id else None)
        or optional_non_empty_str(req.trace_id)
        or req.correlation_id.strip()
        or req.workflow_id
    )

    batch_res = DeviceCommandBatch.create(
        external_batch_id=external_batch_id,
        source_system=source_system,
        source_transport=source_transport,
        command_type=parse_enum(
            payload.get("command_type"), DeviceCommandType, DeviceCommandType.REMOTE_DISCONNECT
        ),
        response_mode=parse_enum(
            payload.get("response_mode"), CommandResponseMode, CommandResponseMode.AGGREGATED_FINAL
        ),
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
    create_res = await deps.command_repo.create_batch_with_commands(batch, commands)
    if create_res.is_err:
        raise_temporal_for_domain_error(create_res.unwrap_err())
    persisted_batch, persisted_cmds = create_res.unwrap()
    for idx, persisted_cmd in enumerate(persisted_cmds):
        if idx % 200 == 0:
            safe_heartbeat(("init_correlation", idx))
        await register_payment_group_correlation(
            deps, batch=persisted_batch, cmd=persisted_cmd, now_utc=now_utc
        )
    await record_command_trace_links(
        deps, trace_id=trace_id, commands=persisted_cmds, now_utc=now_utc
    )
    return InitializeBatchResultDto(
        batch_id=persisted_batch.id,
        external_batch_id=persisted_batch.external_batch_id,
        total_count=persisted_batch.total_count,
        expires_at_utc=persisted_batch.expires_at_utc.astimezone(UTC).isoformat(),
        policy_key=persisted_batch.policy_key,
        already_terminal=persisted_batch.is_terminal,
    )


async def evaluate_disconnect_window(
    deps: DisconnectActivityDeps, req: EvaluateBatchWindowRequestDto
) -> EvaluateBatchWindowResultDto:
    """Evaluate DB DisconnectPolicy & OperationalCalendarEvents for window clearance."""
    batch = await load_batch_or_raise(
        deps, req.batch_id, remediation_hint="Verify the batch was initialized cleanly."
    )
    now_utc = ensure_utc(req.now_utc, fallback_clock=deps.clock)
    effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
    policy = await load_active_policy(deps, effective_policy_key)
    calendar_events = await deps.calendar_repo.list_events(
        start_date=now_utc.date() - timedelta(days=2), active_only=True
    )
    win_res = evaluate_window_policy(
        now_utc=now_utc,
        policy=policy,
        calendar_events=calendar_events,
        expires_at_utc=batch.expires_at_utc,
    )
    if win_res.decision is WindowDecisionKind.DEFER_UNTIL:
        if not batch.is_terminal and batch.status is not DeviceCommandBatchStatus.WAITING_WINDOW:
            tr_res = batch.transition(status=DeviceCommandBatchStatus.WAITING_WINDOW)
            if tr_res.is_err:
                raise_temporal_for_domain_error(tr_res.unwrap_err())
            save_b = await deps.command_repo.save_batch(tr_res.unwrap())
            if save_b.is_err:
                raise_temporal_for_domain_error(save_b.unwrap_err())
        offset = 0
        while True:
            safe_heartbeat(("window_defer", offset))
            pending_page = await deps.command_repo.list_commands_by_batch_and_status(
                batch.id, (DeviceCommandStatus.PENDING,), limit=BATCH_PAGE_SIZE, offset=0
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
            save_c = await deps.command_repo.save_commands(waiting_updates)
            if save_c.is_err:
                raise_temporal_for_domain_error(save_c.unwrap_err())
            offset += len(waiting_updates)
            if len(pending_page) < BATCH_PAGE_SIZE:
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


async def evaluate_and_plan_disconnect_dispatch(
    deps: DisconnectActivityDeps,
    req: PlanDispatchRequestDto,
    *,
    deliver_streaming: StreamingResultDeliverer,
) -> PlanDispatchResultDto:
    """Screen every pending meter for safety, live CIS payment, outages, and HES bindings."""
    batch = await load_batch_or_raise(
        deps, req.batch_id, remediation_hint="Verify the batch exists before planning dispatch."
    )
    now_utc = ensure_utc(req.now_utc, fallback_clock=deps.clock)
    effective_policy_key = (req.policy_key.strip() or batch.policy_key).lower()
    policy = await load_active_policy(deps, effective_policy_key)

    if not batch.is_terminal and batch.status is not DeviceCommandBatchStatus.PROCESSING:
        tr_res = batch.transition(status=DeviceCommandBatchStatus.PROCESSING)
        if tr_res.is_err:
            raise_temporal_for_domain_error(tr_res.unwrap_err())
        save_b = await deps.command_repo.save_batch(tr_res.unwrap())
        if save_b.is_err:
            raise_temporal_for_domain_error(save_b.unwrap_err())
        batch = save_b.unwrap()

    active_commands: list[DeviceCommand] = []
    offset = 0
    while True:
        safe_heartbeat(("plan_load", offset))
        page = await deps.command_repo.list_commands_by_batch_and_status(
            batch.id,
            (DeviceCommandStatus.PENDING, DeviceCommandStatus.WAITING_WINDOW),
            limit=BATCH_PAGE_SIZE,
            offset=offset,
        )
        active_commands.extend(page)
        if len(page) < BATCH_PAGE_SIZE:
            break
        offset += len(page)
    if not active_commands:
        return PlanDispatchResultDto(groups=(), eligible_count=0, pre_terminal_count=0)

    meter_serials = tuple(dict.fromkeys(c.meter_serial for c in active_commands))
    safe_heartbeat(("plan_master_data", len(meter_serials)))
    assets_by_serial: dict[str, MeterAsset] = dict(
        await deps.meter_asset_repo.get_current_by_serials(meter_serials)
    )
    topologies_by_serial = await deps.meter_asset_repo.get_current_topology_by_serials(
        meter_serials
    )
    bindings_by_serial = await deps.meter_hes_binding_repo.get_by_serials(meter_serials)
    open_outage_serials = await deps.meter_event_repo.list_open_event_meter_serials(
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
        await deps.service_point_repo.get_by_codes(sorted(sp_codes_to_lookup))
        if sp_codes_to_lookup
        else {}
    )
    sp_account_map = {code: sp.account_number for code, sp in sp_map.items() if sp.account_number}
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
        dict(await deps.consumer_repo.get_by_account_numbers(unique_accounts))
        if unique_accounts
        else {}
    )
    billing_by_account: dict[str, MeterBillingStatusSnapshot] = {}
    if policy.require_payment_recheck and unique_accounts:
        safe_heartbeat(("plan_cis_billing", len(unique_accounts)))
        cis_res = await fetch_cis_billing_snapshots(
            deps.cis_billing_client,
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
    calendar_events = await deps.calendar_repo.list_events(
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
        on_progress=lambda idx: safe_heartbeat(("plan_eval", idx)),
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
        for save_off in range(0, len(evaluated.updated_commands), BATCH_PAGE_SIZE):
            safe_heartbeat(("plan_save", save_off))
            save_res = await deps.command_repo.save_commands(
                evaluated.updated_commands[save_off : save_off + BATCH_PAGE_SIZE]
            )
            if save_res.is_err:
                raise_temporal_for_domain_error(save_res.unwrap_err())
        for updated_cmd in evaluated.updated_commands:
            if updated_cmd.is_terminal:
                await mark_payment_group_correlation_terminal(
                    deps, command_id=updated_cmd.id, now_utc=now_utc
                )
            elif updated_cmd.account_number is not None:
                await register_payment_group_correlation(
                    deps, batch=batch, cmd=updated_cmd, now_utc=now_utc
                )

    if batch.response_mode is CommandResponseMode.STREAMING:
        for idx, pre_cmd in enumerate(evaluated.pre_terminal_commands):
            if idx % 25 == 0:
                safe_heartbeat(("plan_stream_cb", idx))
            await deliver_streaming(batch=batch, cmd=pre_cmd, correlation_id=req.correlation_id)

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


async def dispatch_hes_command_chunk(
    deps: DisconnectActivityDeps,
    req: DispatchHesChunkRequestDto,
    *,
    deliver_streaming: StreamingResultDeliverer,
) -> DispatchHesChunkResultDto:
    """Dispatch one bounded Claim-Check chunk to an HES and register WorkflowLinks for async."""
    batch = await load_batch_or_raise(
        deps, req.batch_id, remediation_hint="Verify batch initialization succeeded."
    )
    now_utc = ensure_utc(req.now_utc, fallback_clock=deps.clock)
    safe_limit = max(1, req.limit)
    if req.command_ids:
        chunk_commands = await deps.command_repo.get_commands_by_ids(req.command_ids)
        has_more = False
    else:
        fetched = await deps.command_repo.list_pending_commands_for_hes(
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
        safe_heartbeat(("dispatch_chunk", idx))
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
            binding = await deps.meter_hes_binding_repo.get_by_serial(cmd.meter_serial)
            if binding is None:
                term_res = cmd.mark_terminal(
                    status=DeviceCommandStatus.FAILED,
                    reason_code=DisconnectReasonCode.FAILED_NO_HES_BINDING,
                    detail="Failed: meter lost HES binding prior to dispatch.",
                    completed_at_utc=now_utc,
                )
                if term_res.is_ok:
                    saved = await deps.command_repo.save_commands((term_res.unwrap(),))
                    if saved.is_err:
                        raise_temporal_for_domain_error(saved.unwrap_err())
                    if saved.unwrap():
                        await deliver_streaming(
                            batch=batch,
                            cmd=saved.unwrap()[0],
                            correlation_id=req.correlation_id,
                        )
                    await mark_payment_group_correlation_terminal(
                        deps, command_id=cmd.id, now_utc=now_utc
                    )
                failed_count += 1
                continue
            hes_device_id = binding.hes_device_id
            hes_vendor = binding.hes_vendor
            hes_connection_id = hes_connection_id or binding.source_connection_id

        dispatch_res = await dispatch_hes_device_command(
            deps.hes_command_transport,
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
            if is_retryable_delivery_error(err):
                raise_for_retryable_delivery_error(err)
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
                saved = await deps.command_repo.save_commands((term_res.unwrap(),))
                if saved.is_err:
                    raise_temporal_for_domain_error(saved.unwrap_err())
                if saved.unwrap():
                    await deliver_streaming(
                        batch=batch, cmd=saved.unwrap()[0], correlation_id=req.correlation_id
                    )
                await mark_payment_group_correlation_terminal(
                    deps, command_id=cmd.id, now_utc=now_utc
                )
            failed_count += 1
            continue

        outcome = dispatch_res.unwrap()
        dispatched_at = max(now_utc, outcome.dispatched_at_utc)
        await mark_payment_group_correlation_terminal(
            deps, command_id=cmd.id, now_utc=dispatched_at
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
            saved = await deps.command_repo.save_commands((term_res.unwrap(),))
            if saved.is_err:
                raise_temporal_for_domain_error(saved.unwrap_err())
            persisted_cmd = saved.unwrap()[0] if saved.unwrap() else term_res.unwrap()
            delivered_cmd = await deliver_streaming(
                batch=batch, cmd=persisted_cmd, correlation_id=req.correlation_id
            )
            await record_command_trace_links(
                deps,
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
            saved = await deps.command_repo.save_commands((async_cmd,))
            if saved.is_err:
                raise_temporal_for_domain_error(saved.unwrap_err())
            await register_async_hes_workflow_link(
                deps,
                batch=batch,
                cmd=async_cmd,
                hes_vendor=outcome.hes_vendor,
                hes_command_id=outcome.hes_command_id,
                hes_connection_id=outcome.hes_connection_id,
                now_utc=dispatched_at,
            )
            await record_command_trace_links(
                deps,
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


__all__ = [
    "BATCH_PAGE_SIZE",
    "DisconnectActivityDeps",
    "HesCommandCancelResult",
    "HesCommandDispatchResult",
    "StreamingResultDeliverer",
    "best_effort_hes_cancel",
    "cancel_hes_device_command",
    "const_clock",
    "dispatch_hes_command_chunk",
    "dispatch_hes_device_command",
    "ensure_utc",
    "evaluate_and_plan_disconnect_dispatch",
    "evaluate_disconnect_window",
    "fetch_cis_billing_snapshots",
    "initialize_disconnect_batch",
    "is_retryable_delivery_error",
    "load_active_policy",
    "load_all_batch_commands",
    "load_batch_or_raise",
    "mark_payment_group_correlation_terminal",
    "raise_for_retryable_delivery_error",
    "record_command_trace_links",
    "register_async_hes_workflow_link",
    "register_payment_group_correlation",
]

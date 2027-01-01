"""Pure contracts, constants, and typed DTOs for GOLD Hub-and-Spoke Entity Sync."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

from energy.use_cases.entity_sync._enums import (
    ENTITY_SYNC_INBOUND_CONSUMER_GROUP,
    ENTITY_SYNC_INBOUND_TOPIC,
    ENTITY_SYNC_INBOUND_TRIGGER_NAME,
    ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP,
    ENTITY_SYNC_OUTBOUND_TOPIC,
    ENTITY_SYNC_OUTBOUND_TRIGGER_NAME,
    ENTITY_SYNC_STREAM_TASK_QUEUE,
    ENTITY_SYNC_WORKFLOW_ID_PREFIX,
    INITIAL_PUSH_DEFAULT_BATCH_SIZE,
    INITIAL_PUSH_MAX_PAGES_PER_RUN,
    OUTBOUND_FANOUT_MAX_CONCURRENCY,
    PENDING_EXTERNAL_ID_PREFIX,
    WORKFLOW_CONSUMER_INITIAL_PUSH,
    WORKFLOW_CONSUMER_SYNC,
    ConsumerTargetAppSlug,
    EntitySyncErrorCode,
    EntitySyncIdPrefix,
    InboundSuppressionReason,
)
from entity_map import GemOperation, GemSyncStatus
from seedwork import DomainError, JsonDict, Result, ValidationError, generate_id


def _require_str_fields(
    raw: JsonDict, keys: tuple[str, ...], *, code: EntitySyncErrorCode, label: str
) -> DomainError | None:
    for key in keys:
        val = raw.get(key)
        if not isinstance(val, str) or not val.strip():
            return ValidationError(
                code=code.value,
                message=f"{label} missing non-empty string field '{key}'.",
                remediation_hint=f"Provide all required fields in {label}.",
            )
    return None


def _opt_str(raw: JsonDict, key: str) -> str | None:
    val = raw.get(key)
    return val.strip() if isinstance(val, str) and val.strip() else None


@dataclass(frozen=True)
class EntityCrudInboundCommand:
    """Normalized Step-1 inbound CRUD event arriving from any connected app."""

    connection_id: str
    app_slug: str
    external_entity: str
    external_id: str
    operation: GemOperation
    account_number: str
    payload: JsonDict
    trace_id: str
    source_updated_at_utc: datetime
    source_event_id: str | None = None
    source_workflow_id: str | None = None
    initial_discovery_mode: bool = False
    is_primary: bool = False

    @classmethod
    def from_json_dict(cls, raw: JsonDict) -> Result[EntityCrudInboundCommand, DomainError]:
        err = _require_str_fields(
            raw,
            (
                "connection_id",
                "app_slug",
                "external_entity",
                "external_id",
                "operation",
                "account_number",
                "trace_id",
                "source_updated_at_utc",
            ),
            code=EntitySyncErrorCode.INVALID_INBOUND_COMMAND,
            label="Inbound CRUD command",
        )
        if err is not None:
            return Result.fail(err)
        try:
            op = GemOperation(str(raw["operation"]).strip().upper())
            ts = datetime.fromisoformat(str(raw["source_updated_at_utc"])).astimezone(UTC)
        except (ValueError, KeyError) as exc:
            return Result.fail(
                ValidationError(
                    code=EntitySyncErrorCode.INVALID_INBOUND_COMMAND.value,
                    message=f"Invalid operation or source_updated_at_utc: {exc}",
                    remediation_hint="Provide a valid GemOperation and ISO-8601 UTC timestamp.",
                )
            )
        payload_raw = raw.get("payload")
        return Result.ok(
            cls(
                connection_id=str(raw["connection_id"]).strip(),
                app_slug=str(raw["app_slug"]).strip().lower(),
                external_entity=str(raw["external_entity"]).strip(),
                external_id=str(raw["external_id"]).strip(),
                operation=op,
                account_number=str(raw["account_number"]).strip(),
                payload=dict(payload_raw) if isinstance(payload_raw, dict) else {},
                trace_id=str(raw["trace_id"]).strip(),
                source_updated_at_utc=ts,
                source_event_id=_opt_str(raw, "source_event_id"),
                source_workflow_id=_opt_str(raw, "source_workflow_id"),
                initial_discovery_mode=bool(raw.get("initial_discovery_mode", False)),
                is_primary=bool(raw.get("is_primary", False)),
            )
        )


@dataclass(frozen=True)
class EntitySyncOutboundIntent:
    """Atomic Step-1 -> Step-2 fan-out intent published to integrena.entity_sync.outbound."""

    intent_id: str
    route_id: str
    group_id: str
    entity_type: str
    operation: GemOperation
    source_connection_id: str
    target_connection_id: str
    target_app_slug: str
    target_external_entity: str
    target_external_id: str | None
    canonical_fields: JsonDict
    projected_hash: str
    origin_trace_id: str
    source_updated_at_utc: datetime
    source_workflow_id: str | None = None

    @classmethod
    def create(
        cls,
        *,
        route_id: str,
        group_id: str,
        entity_type: str,
        operation: GemOperation,
        source_connection_id: str,
        target_connection_id: str,
        target_app_slug: str,
        target_external_entity: str,
        target_external_id: str | None,
        canonical_fields: JsonDict,
        projected_hash: str,
        origin_trace_id: str,
        source_updated_at_utc: datetime,
        source_workflow_id: str | None = None,
        intent_id: str | None = None,
    ) -> EntitySyncOutboundIntent:
        return cls(
            intent_id=intent_id or generate_id(EntitySyncIdPrefix.INTENT),
            route_id=route_id,
            group_id=group_id,
            entity_type=entity_type,
            operation=operation,
            source_connection_id=source_connection_id,
            target_connection_id=target_connection_id,
            target_app_slug=target_app_slug,
            target_external_entity=target_external_entity,
            target_external_id=target_external_id,
            canonical_fields=dict(canonical_fields),
            projected_hash=projected_hash,
            origin_trace_id=origin_trace_id,
            source_updated_at_utc=source_updated_at_utc.astimezone(UTC),
            source_workflow_id=source_workflow_id,
        )

    @property
    def idempotency_key(self) -> str:
        return f"ig_sync:{self.route_id}:{self.group_id}:{self.operation.value}:{self.projected_hash[:16]}"

    def to_json_dict(self) -> JsonDict:
        return {
            "intent_id": self.intent_id,
            "route_id": self.route_id,
            "group_id": self.group_id,
            "entity_type": self.entity_type,
            "operation": self.operation.value,
            "source_connection_id": self.source_connection_id,
            "target_connection_id": self.target_connection_id,
            "target_app_slug": self.target_app_slug,
            "target_external_entity": self.target_external_entity,
            "target_external_id": self.target_external_id,
            "canonical_fields": dict(self.canonical_fields),
            "projected_hash": self.projected_hash,
            "origin_trace_id": self.origin_trace_id,
            "source_updated_at_utc": self.source_updated_at_utc.isoformat(),
            "source_workflow_id": self.source_workflow_id,
        }

    @classmethod
    def from_json_dict(cls, raw: JsonDict) -> Result[EntitySyncOutboundIntent, DomainError]:
        err = _require_str_fields(
            raw,
            (
                "intent_id",
                "route_id",
                "group_id",
                "entity_type",
                "operation",
                "source_connection_id",
                "target_connection_id",
                "target_app_slug",
                "target_external_entity",
                "projected_hash",
                "origin_trace_id",
                "source_updated_at_utc",
            ),
            code=EntitySyncErrorCode.INVALID_SYNC_INTENT,
            label="Outbound sync intent",
        )
        if err is not None:
            return Result.fail(err)
        try:
            op = GemOperation(str(raw["operation"]).strip().upper())
            ts = datetime.fromisoformat(str(raw["source_updated_at_utc"])).astimezone(UTC)
        except (ValueError, KeyError) as exc:
            return Result.fail(
                ValidationError(
                    code=EntitySyncErrorCode.INVALID_SYNC_INTENT.value,
                    message=f"Invalid operation or timestamp in sync intent: {exc}",
                    remediation_hint="Use ISO-8601 UTC timestamp and GemOperation enum value.",
                )
            )
        fields_raw = raw.get("canonical_fields")
        return Result.ok(
            cls(
                intent_id=str(raw["intent_id"]).strip(),
                route_id=str(raw["route_id"]).strip(),
                group_id=str(raw["group_id"]).strip(),
                entity_type=str(raw["entity_type"]).strip(),
                operation=op,
                source_connection_id=str(raw["source_connection_id"]).strip(),
                target_connection_id=str(raw["target_connection_id"]).strip(),
                target_app_slug=str(raw["target_app_slug"]).strip(),
                target_external_entity=str(raw["target_external_entity"]).strip(),
                target_external_id=_opt_str(raw, "target_external_id"),
                canonical_fields=dict(fields_raw) if isinstance(fields_raw, dict) else {},
                projected_hash=str(raw["projected_hash"]).strip(),
                origin_trace_id=str(raw["origin_trace_id"]).strip(),
                source_updated_at_utc=ts,
                source_workflow_id=_opt_str(raw, "source_workflow_id"),
            )
        )


@dataclass(frozen=True)
class InboundSyncOutcome:
    """Result returned by Step-1 ConsumerInboundSyncProcessor."""

    group_id: str
    consumer_id: str | None
    gem_entry_id: str
    matched_existing: bool
    suppressed_echo: bool
    suppressed_reason: InboundSuppressionReason | None
    dispatched_intents: tuple[EntitySyncOutboundIntent, ...]


@dataclass(frozen=True)
class OutboundDispatchOutcome:
    """Result returned by Step-2 ConsumerOutboundSyncProcessor for one target app."""

    route_id: str
    group_id: str
    target_connection_id: str
    target_external_id: str | None
    status: GemSyncStatus
    delivery_ledger_id: str | None
    error_code: str | None = None
    http_status_code: int | None = None
    requires_broker_nack: bool = False


@dataclass(frozen=True)
class InitialPushWorkflowInput:
    """Cursor-loop input for ConsumerInitialPushWorkflow (seeds a new target app)."""

    route_id: str
    target_connection_id: str
    target_app_slug: str
    target_external_entity: str
    origin_trace_id: str
    after_consumer_id: str | None = None
    batch_size: int = INITIAL_PUSH_DEFAULT_BATCH_SIZE
    total_dispatched_so_far: int = 0
    total_failed_so_far: int = 0


@dataclass(frozen=True)
class InitialPushWorkflowResult:
    """Summary returned when ConsumerInitialPushWorkflow completes all pages."""

    route_id: str
    target_connection_id: str
    total_dispatched: int
    total_failed: int


@dataclass(frozen=True)
class InitialPushPageResult:
    """Single-page activity result returned to ConsumerInitialPushWorkflow."""

    dispatched_count: int
    failed_count: int
    next_cursor_id: str | None
    has_more: bool


__all__ = [
    "ENTITY_SYNC_INBOUND_CONSUMER_GROUP",
    "ENTITY_SYNC_INBOUND_TOPIC",
    "ENTITY_SYNC_INBOUND_TRIGGER_NAME",
    "ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP",
    "ENTITY_SYNC_OUTBOUND_TOPIC",
    "ENTITY_SYNC_OUTBOUND_TRIGGER_NAME",
    "ENTITY_SYNC_STREAM_TASK_QUEUE",
    "ENTITY_SYNC_WORKFLOW_ID_PREFIX",
    "INITIAL_PUSH_DEFAULT_BATCH_SIZE",
    "INITIAL_PUSH_MAX_PAGES_PER_RUN",
    "OUTBOUND_FANOUT_MAX_CONCURRENCY",
    "PENDING_EXTERNAL_ID_PREFIX",
    "WORKFLOW_CONSUMER_INITIAL_PUSH",
    "WORKFLOW_CONSUMER_SYNC",
    "ConsumerTargetAppSlug",
    "EntityCrudInboundCommand",
    "EntitySyncErrorCode",
    "EntitySyncIdPrefix",
    "EntitySyncOutboundIntent",
    "InboundSuppressionReason",
    "InboundSyncOutcome",
    "InitialPushPageResult",
    "InitialPushWorkflowInput",
    "InitialPushWorkflowResult",
    "OutboundDispatchOutcome",
]

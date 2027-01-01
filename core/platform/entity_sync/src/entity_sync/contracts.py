"""Pure command and outbound intent contracts for platform Hub-and-Spoke Entity Sync."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

from entity_map.domain import GemOperation
from entity_sync._enums import (
    ENTITY_SYNC_INBOUND_CONSUMER_GROUP,
    ENTITY_SYNC_INBOUND_TOPIC,
    ENTITY_SYNC_INBOUND_TRIGGER_NAME,
    ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP,
    ENTITY_SYNC_OUTBOUND_TOPIC,
    ENTITY_SYNC_OUTBOUND_TRIGGER_NAME,
    ENTITY_SYNC_PASSTHROUGH_MODULES,
    ENTITY_SYNC_STREAM_TASK_QUEUE,
    ENTITY_SYNC_WORKFLOW_ID_PREFIX,
    INITIAL_PUSH_DEFAULT_BATCH_SIZE,
    INITIAL_PUSH_MAX_PAGES_PER_RUN,
    OUTBOUND_FANOUT_MAX_CONCURRENCY,
    PENDING_EXTERNAL_ID_PREFIX,
    WORKFLOW_ENTITY_INITIAL_PUSH,
    EntitySyncAuditAction,
    EntitySyncErrorCode,
    EntitySyncIdPrefix,
    InboundSuppressionReason,
)
from entity_sync._record_contracts import (
    EntityAppRowDto,
    EntityInitialPushInput,
    EntityInitialPushPageResult,
    EntityInitialPushResult,
    OutboundDispatchOutcome,
    ParentEntityRef,
    SyncableEntityRecord,
)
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
    """Normalized Step-1 inbound CRUD event arriving from any connected app for any entity."""

    entity_type: str
    connection_id: str
    app_slug: str
    external_entity: str
    external_id: str
    operation: GemOperation
    natural_key: str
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
                "entity_type",
                "connection_id",
                "app_slug",
                "external_entity",
                "external_id",
                "operation",
                "natural_key",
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
                entity_type=str(raw["entity_type"]).strip().upper(),
                connection_id=str(raw["connection_id"]).strip(),
                app_slug=str(raw["app_slug"]).strip().lower(),
                external_entity=str(raw["external_entity"]).strip(),
                external_id=str(raw["external_id"]).strip(),
                operation=op,
                natural_key=str(raw["natural_key"]).strip(),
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
    natural_key: str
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
    required_parent_entity_type: str | None = None
    required_parent_natural_key: str | None = None
    required_parent_field_name: str | None = None
    required_parent_label: str | None = None

    @classmethod
    def create(
        cls,
        *,
        route_id: str,
        group_id: str,
        entity_type: str,
        natural_key: str,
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
        parent_ref: ParentEntityRef | None = None,
        intent_id: str | None = None,
    ) -> EntitySyncOutboundIntent:
        return cls(
            intent_id=intent_id or generate_id(EntitySyncIdPrefix.INTENT),
            route_id=route_id,
            group_id=group_id,
            entity_type=entity_type.strip().upper(),
            natural_key=natural_key.strip(),
            operation=operation,
            source_connection_id=source_connection_id,
            target_connection_id=target_connection_id,
            target_app_slug=target_app_slug.strip().lower(),
            target_external_entity=target_external_entity,
            target_external_id=target_external_id,
            canonical_fields=dict(canonical_fields),
            projected_hash=projected_hash,
            origin_trace_id=origin_trace_id,
            source_updated_at_utc=source_updated_at_utc.astimezone(UTC),
            source_workflow_id=source_workflow_id,
            required_parent_entity_type=(
                parent_ref.entity_type.strip().upper() if parent_ref is not None else None
            ),
            required_parent_natural_key=(
                parent_ref.natural_key.strip() if parent_ref is not None else None
            ),
            required_parent_field_name=(
                parent_ref.target_field_name.strip() if parent_ref is not None else None
            ),
            required_parent_label=(
                parent_ref.display_label.strip() if parent_ref is not None else None
            ),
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
            "natural_key": self.natural_key,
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
            "required_parent_entity_type": self.required_parent_entity_type,
            "required_parent_natural_key": self.required_parent_natural_key,
            "required_parent_field_name": self.required_parent_field_name,
            "required_parent_label": self.required_parent_label,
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
                "natural_key",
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
                entity_type=str(raw["entity_type"]).strip().upper(),
                natural_key=str(raw["natural_key"]).strip(),
                operation=op,
                source_connection_id=str(raw["source_connection_id"]).strip(),
                target_connection_id=str(raw["target_connection_id"]).strip(),
                target_app_slug=str(raw["target_app_slug"]).strip().lower(),
                target_external_entity=str(raw["target_external_entity"]).strip(),
                target_external_id=_opt_str(raw, "target_external_id"),
                canonical_fields=dict(fields_raw) if isinstance(fields_raw, dict) else {},
                projected_hash=str(raw["projected_hash"]).strip(),
                origin_trace_id=str(raw["origin_trace_id"]).strip(),
                source_updated_at_utc=ts,
                source_workflow_id=_opt_str(raw, "source_workflow_id"),
                required_parent_entity_type=_opt_str(raw, "required_parent_entity_type"),
                required_parent_natural_key=_opt_str(raw, "required_parent_natural_key"),
                required_parent_field_name=_opt_str(raw, "required_parent_field_name"),
                required_parent_label=_opt_str(raw, "required_parent_label"),
            )
        )


@dataclass(frozen=True)
class InboundSyncOutcome:
    """Result returned by Step-1 EntityInboundSyncProcessor."""

    group_id: str
    entity_type: str
    record_id: str | None
    gem_entry_id: str
    matched_existing: bool
    suppressed_echo: bool
    suppressed_reason: InboundSuppressionReason | None
    dispatched_intents: tuple[EntitySyncOutboundIntent, ...]


__all__ = [
    "ENTITY_SYNC_INBOUND_CONSUMER_GROUP",
    "ENTITY_SYNC_INBOUND_TOPIC",
    "ENTITY_SYNC_INBOUND_TRIGGER_NAME",
    "ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP",
    "ENTITY_SYNC_OUTBOUND_TOPIC",
    "ENTITY_SYNC_OUTBOUND_TRIGGER_NAME",
    "ENTITY_SYNC_PASSTHROUGH_MODULES",
    "ENTITY_SYNC_STREAM_TASK_QUEUE",
    "ENTITY_SYNC_WORKFLOW_ID_PREFIX",
    "INITIAL_PUSH_DEFAULT_BATCH_SIZE",
    "INITIAL_PUSH_MAX_PAGES_PER_RUN",
    "OUTBOUND_FANOUT_MAX_CONCURRENCY",
    "PENDING_EXTERNAL_ID_PREFIX",
    "WORKFLOW_ENTITY_INITIAL_PUSH",
    "EntityAppRowDto",
    "EntityCrudInboundCommand",
    "EntityInitialPushInput",
    "EntityInitialPushPageResult",
    "EntityInitialPushResult",
    "EntitySyncAuditAction",
    "EntitySyncErrorCode",
    "EntitySyncIdPrefix",
    "EntitySyncOutboundIntent",
    "InboundSuppressionReason",
    "InboundSyncOutcome",
    "OutboundDispatchOutcome",
    "ParentEntityRef",
    "SyncableEntityRecord",
]

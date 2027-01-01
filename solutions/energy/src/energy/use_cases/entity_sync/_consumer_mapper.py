"""Shared pure Consumer payload parsers & builders for Step-1 inbound and Step-2 outbound sync."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal, InvalidOperation

from energy.domain.models import (
    Consumer,
    ConsumerLifecycleStatus,
    ConsumerRecordLifecycleState,
    ConsumerType,
    EnergyEntity,
)
from energy.use_cases.entity_sync.contracts import (
    EntityCrudInboundCommand,
    EntitySyncErrorCode,
    EntitySyncOutboundIntent,
)
from entity_map import (
    ConflictResolutionDecision,
    EntitySyncRoute,
    GemLifecycleState,
    GemMatchStatus,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    compute_route_projected_hash,
    evaluate_sync_conflict,
)
from seedwork import DomainError, JsonDict, JsonValue, Result, ValidationError

_CONSUMER_ENTITY_TYPE = EnergyEntity.CONSUMER.value

ALL_CONSUMER_SYNC_FIELDS: tuple[str, ...] = (
    "account_number",
    "full_name",
    "consumer_type",
    "email",
    "phone",
    "billing_cycle",
    "tariff_category",
    "sanctioned_load_kw",
    "lifecycle_status",
    "is_life_support",
    "is_critical_infrastructure",
)


def opt_clean_str(val: JsonValue) -> str | None:
    """Return a trimmed non-empty string or None."""
    if isinstance(val, str) and val.strip():
        return val.strip()
    return None


def parse_optional_decimal(raw: JsonValue) -> Result[Decimal | None, DomainError]:
    """Parse a JSON numeric or decimal string into Decimal, failing closed on invalid input."""
    if raw is None or raw == "":
        return Result.ok(None)
    if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
        return Result.fail(
            ValidationError(
                code=EntitySyncErrorCode.INVALID_SANCTIONED_LOAD.value,
                message="sanctioned_load_kw must be numeric.",
                remediation_hint="Provide sanctioned_load_kw as a number or decimal string.",
            )
        )
    try:
        return Result.ok(Decimal(str(raw)))
    except InvalidOperation:
        return Result.fail(
            ValidationError(
                code=EntitySyncErrorCode.INVALID_SANCTIONED_LOAD.value,
                message="sanctioned_load_kw is not a valid decimal.",
                remediation_hint="Provide sanctioned_load_kw as a valid decimal string.",
            )
        )


def parse_consumer_type(raw: JsonValue) -> ConsumerType:
    """Parse ConsumerType with RESIDENTIAL fallback."""
    clean = opt_clean_str(raw)
    if clean is not None:
        try:
            return ConsumerType(clean.upper())
        except ValueError:
            return ConsumerType.RESIDENTIAL
    return ConsumerType.RESIDENTIAL


def parse_lifecycle_status(raw: JsonValue, *, operation: GemOperation) -> ConsumerLifecycleStatus:
    """Parse ConsumerLifecycleStatus, forcing PERMANENT_DISCONNECTED on DELETE."""
    if operation is GemOperation.DELETE:
        return ConsumerLifecycleStatus.PERMANENT_DISCONNECTED
    clean = opt_clean_str(raw)
    if clean is not None:
        try:
            return ConsumerLifecycleStatus(clean.upper())
        except ValueError:
            return ConsumerLifecycleStatus.ACTIVE
    return ConsumerLifecycleStatus.ACTIVE


def build_inbound_consumer(
    cmd: EntityCrudInboundCommand,
    *,
    group_id: str,
    now_utc: datetime,
    existing_id: str | None,
) -> Result[Consumer, DomainError]:
    """Build a per-app standardized Consumer from a Step-1 inbound CRUD command."""
    payload = cmd.payload
    full_name = opt_clean_str(payload.get("full_name")) or opt_clean_str(
        payload.get("customer_name")
    )
    if full_name is None:
        if cmd.operation is GemOperation.DELETE:
            full_name = cmd.account_number
        else:
            return Result.fail(
                ValidationError(
                    code=EntitySyncErrorCode.MISSING_CONSUMER_NAME.value,
                    message="Consumer inbound payload requires non-empty full_name.",
                    remediation_hint="Include full_name in Consumer CRUD payload.",
                )
            )
    load_res = parse_optional_decimal(payload.get("sanctioned_load_kw"))
    if load_res.is_err:
        return Result.fail(load_res.unwrap_err())
    raw_vendor = payload.get("vendor_attributes")
    vendor_attrs: JsonDict | None = dict(raw_vendor) if isinstance(raw_vendor, dict) else None
    record_state = (
        ConsumerRecordLifecycleState.DELETED
        if cmd.operation is GemOperation.DELETE
        else ConsumerRecordLifecycleState.ACTIVE
    )
    return Consumer.create(
        consumer_id=existing_id,
        account_number=cmd.account_number,
        full_name=full_name,
        consumer_type=parse_consumer_type(payload.get("consumer_type")),
        email=opt_clean_str(payload.get("email")),
        phone=opt_clean_str(payload.get("phone")),
        billing_cycle=opt_clean_str(payload.get("billing_cycle")),
        tariff_category=opt_clean_str(payload.get("tariff_category")),
        sanctioned_load_kw=load_res.unwrap(),
        lifecycle_status=parse_lifecycle_status(
            payload.get("lifecycle_status") or payload.get("status"),
            operation=cmd.operation,
        ),
        is_life_support=bool(payload.get("is_life_support", False)),
        is_critical_infrastructure=bool(payload.get("is_critical_infrastructure", False)),
        group_id=group_id,
        external_entity_id=cmd.external_id,
        is_primary=cmd.is_primary,
        record_lifecycle_state=record_state,
        vendor_attributes=vendor_attrs,
        source_connection_id=cmd.connection_id,
        source_event_id=cmd.source_event_id,
        updated_at_utc=now_utc,
    )


def build_outbound_target_consumer(
    *,
    intent: EntitySyncOutboundIntent,
    target_external_id: str,
    existing_id: str | None,
    now_utc: datetime,
) -> Result[Consumer, DomainError]:
    """Build a per-app standardized Consumer row representing a target app's synced state."""
    fields = intent.canonical_fields
    account_number = opt_clean_str(fields.get("account_number")) or intent.group_id
    full_name = opt_clean_str(fields.get("full_name")) or account_number
    load_res = parse_optional_decimal(fields.get("sanctioned_load_kw"))
    sanctioned_load = load_res.unwrap() if load_res.is_ok else None
    record_state = (
        ConsumerRecordLifecycleState.DELETED
        if intent.operation is GemOperation.DELETE
        else ConsumerRecordLifecycleState.ACTIVE
    )
    return Consumer.create(
        consumer_id=existing_id,
        account_number=account_number,
        full_name=full_name,
        consumer_type=parse_consumer_type(fields.get("consumer_type")),
        email=opt_clean_str(fields.get("email")),
        phone=opt_clean_str(fields.get("phone")),
        billing_cycle=opt_clean_str(fields.get("billing_cycle")),
        tariff_category=opt_clean_str(fields.get("tariff_category")),
        sanctioned_load_kw=sanctioned_load,
        lifecycle_status=parse_lifecycle_status(
            fields.get("lifecycle_status"), operation=intent.operation
        ),
        is_life_support=bool(fields.get("is_life_support", False)),
        is_critical_infrastructure=bool(fields.get("is_critical_infrastructure", False)),
        group_id=intent.group_id,
        external_entity_id=target_external_id,
        is_primary=False,
        record_lifecycle_state=record_state,
        source_connection_id=intent.target_connection_id,
        source_event_id=intent.intent_id,
        updated_at_utc=now_utc,
    )


def build_route_outbound_intent(
    *,
    cmd: EntityCrudInboundCommand,
    route: EntitySyncRoute,
    group_id: str,
    canonical_fields: JsonDict,
    target_conn_id: str,
    target_sibling: GlobalEntityMapEntry | None,
    target_consumer: Consumer | None,
    app_slug_by_connection_id: Mapping[str, str],
) -> tuple[EntitySyncOutboundIntent | None, bool]:
    """Evaluate echo hash & conflict policy for one route and build its outbound intent."""
    route_hash = compute_route_projected_hash(canonical_fields, route.synced_fields)
    if (
        cmd.operation is not GemOperation.DELETE
        and target_sibling is not None
        and target_sibling.last_synced_hash == route_hash
    ):
        return None, False
    if cmd.operation is GemOperation.DELETE:
        fields_to_send: JsonDict = {"account_number": cmd.account_number}
    else:
        existing_fields = target_consumer.to_sync_field_map() if target_consumer is not None else {}
        route_fields = route.synced_fields or ALL_CONSUMER_SYNC_FIELDS
        conflict = evaluate_sync_conflict(
            policy=route.conflict_policy,
            incoming_fields={k: canonical_fields[k] for k in route_fields if k in canonical_fields},
            existing_fields={k: existing_fields[k] for k in route_fields if k in existing_fields},
            incoming_event_at_utc=cmd.source_updated_at_utc,
            existing_event_at_utc=(target_sibling.last_event_at_utc if target_sibling else None),
            incoming_is_primary=cmd.is_primary,
            field_owners=route.field_owners_map,
            incoming_connection_id=cmd.connection_id,
        )
        if conflict.decision is ConflictResolutionDecision.FLAG_CONFLICT:
            return None, True
        if conflict.decision is ConflictResolutionDecision.KEEP_EXISTING:
            return None, False
        fields_to_send = dict(conflict.winning_fields)
        fields_to_send["account_number"] = cmd.account_number
        route_hash = compute_route_projected_hash(fields_to_send, route.synced_fields)
        if target_sibling is not None and target_sibling.last_synced_hash == route_hash:
            return None, False

    target_ext_entity = target_sibling.external_entity if target_sibling else cmd.external_entity
    target_slug = app_slug_by_connection_id.get(
        target_conn_id,
        target_sibling.external_system if target_sibling else target_conn_id,
    )
    intent = EntitySyncOutboundIntent.create(
        route_id=route.id,
        group_id=group_id,
        entity_type=_CONSUMER_ENTITY_TYPE,
        operation=cmd.operation,
        source_connection_id=cmd.connection_id,
        target_connection_id=target_conn_id,
        target_app_slug=target_slug,
        target_external_entity=target_ext_entity,
        target_external_id=target_sibling.external_id if target_sibling else None,
        canonical_fields=fields_to_send,
        projected_hash=route_hash,
        origin_trace_id=cmd.trace_id,
        source_updated_at_utc=cmd.source_updated_at_utc,
        source_workflow_id=cmd.source_workflow_id,
    )
    return intent, False


def build_synced_target_gem_entry(
    *,
    intent: EntitySyncOutboundIntent,
    saved_target: Consumer,
    target_external_id: str,
    external_system: str,
    existing_gem_id: str | None,
    now_utc: datetime,
) -> Result[GlobalEntityMapEntry, DomainError]:
    """Build the target app's SYNCED GlobalEntityMapEntry after successful HTTP dispatch."""
    return GlobalEntityMapEntry.create(
        group_id=intent.group_id,
        entity_type=_CONSUMER_ENTITY_TYPE,
        canonical_row_id=saved_target.id,
        connection_id=intent.target_connection_id,
        external_system=external_system,
        external_entity=intent.target_external_entity,
        external_id=target_external_id,
        natural_key=saved_target.account_number,
        is_origin=False,
        lifecycle_state=(
            GemLifecycleState.DELETED
            if intent.operation is GemOperation.DELETE
            else GemLifecycleState.ACTIVE
        ),
        match_status=GemMatchStatus.MATCHED,
        sync_status=GemSyncStatus.SYNCED,
        last_synced_hash=intent.projected_hash,
        last_operation=intent.operation,
        last_trace_id=intent.origin_trace_id,
        last_error_code=None,
        last_error_summary=None,
        last_event_at_utc=intent.source_updated_at_utc,
        last_synced_at_utc=now_utc,
        now_utc=now_utc,
        entry_id=existing_gem_id,
    )


__all__ = [
    "ALL_CONSUMER_SYNC_FIELDS",
    "build_inbound_consumer",
    "build_outbound_target_consumer",
    "build_route_outbound_intent",
    "build_synced_target_gem_entry",
    "opt_clean_str",
    "parse_consumer_type",
    "parse_lifecycle_status",
    "parse_optional_decimal",
]

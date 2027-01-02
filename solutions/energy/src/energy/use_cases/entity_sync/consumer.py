"""Consumer 2-way CRUD entity sync mapping and declarative adapter (API-safe)."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal, InvalidOperation
from types import MappingProxyType

from database import SessionProviderPort
from energy.data.repositories import DatabaseProviderConsumerRepository
from energy.domain.models import (
    Consumer,
    ConsumerLifecycleStatus,
    ConsumerRepositoryPort,
    ConsumerType,
    EnergyEntity,
    EntityRecordLifecycleState,
)
from entity_map.domain import GemOperation
from entity_sync import (
    EntityAppRowDto,
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    PiiMaskers,
    RepositorySyncAdapter,
    SyncableEntityRecord,
)
from seedwork import (
    DomainError,
    JsonDict,
    JsonValue,
    Result,
    ValidationError,
    optional_non_empty_str,
)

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

CONSUMER_OUTBOUND_ENDPOINTS: Mapping[str, str] = MappingProxyType(
    {
        "sap_isu": "/api/v1/consumers",
        "oracle_mdm": "/api/v1/accounts",
        "oms": "/api/v1/customers",
        "consumer_portal": "/api/v1/users",
    }
)


def parse_decimal(raw: JsonValue) -> Result[Decimal | None, DomainError]:
    if raw is None or raw == "":
        return Result.ok(None)
    if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
        return Result.fail(
            ValidationError(
                code="INVALID_SANCTIONED_LOAD",
                message="sanctioned_load_kw must be numeric.",
            )
        )
    try:
        return Result.ok(Decimal(str(raw)))
    except InvalidOperation:
        return Result.fail(
            ValidationError(
                code="INVALID_SANCTIONED_LOAD",
                message="sanctioned_load_kw is not a valid decimal.",
            )
        )


def parse_consumer_type(raw: JsonValue) -> ConsumerType:
    clean = optional_non_empty_str(raw)
    try:
        return ConsumerType(clean.upper()) if clean is not None else ConsumerType.RESIDENTIAL
    except ValueError:
        return ConsumerType.RESIDENTIAL


def parse_consumer_lifecycle(raw: JsonValue, *, op: GemOperation) -> ConsumerLifecycleStatus:
    if op is GemOperation.DELETE:
        return ConsumerLifecycleStatus.PERMANENT_DISCONNECTED
    clean = optional_non_empty_str(raw)
    try:
        return (
            ConsumerLifecycleStatus(clean.upper())
            if clean is not None
            else ConsumerLifecycleStatus.ACTIVE
        )
    except ValueError:
        return ConsumerLifecycleStatus.ACTIVE


def consumer_to_sync_record(consumer: Consumer) -> SyncableEntityRecord:
    return SyncableEntityRecord(
        id=consumer.id,
        entity_type=EnergyEntity.CONSUMER.value,
        natural_key=consumer.account_number,
        lifecycle_status=consumer.lifecycle_status.value,
        record_lifecycle_state=consumer.record_lifecycle_state.value,
        sync_fields=consumer.to_sync_field_map(),
        group_id=consumer.group_id,
        source_connection_id=consumer.source_connection_id,
        external_entity_id=consumer.external_entity_id,
        is_primary=consumer.is_primary,
        updated_at_utc=consumer.updated_at_utc,
    )


def build_consumer(
    *,
    account_number: str,
    fields: JsonDict,
    operation: GemOperation,
    group_id: str,
    connection_id: str,
    external_entity_id: str,
    is_primary: bool,
    source_event_id: str | None,
    existing_id: str | None,
    now_utc: datetime | None,
    require_name: bool,
) -> Result[Consumer, DomainError]:
    full_name = optional_non_empty_str(fields.get("full_name")) or optional_non_empty_str(
        fields.get("customer_name")
    )
    if full_name is None:
        if require_name and operation is not GemOperation.DELETE:
            return Result.fail(
                ValidationError(
                    code="MISSING_CONSUMER_NAME",
                    message="Consumer inbound payload requires non-empty full_name.",
                    remediation_hint="Include full_name (or customer_name) in the Consumer payload.",
                )
            )
        full_name = account_number
    load_res = parse_decimal(fields.get("sanctioned_load_kw"))
    if load_res.is_err and require_name:
        return Result.fail(load_res.unwrap_err())
    raw_vendor = fields.get("vendor_attributes")
    vendor_attrs: JsonDict | None = dict(raw_vendor) if isinstance(raw_vendor, dict) else None
    rec_state = (
        EntityRecordLifecycleState.DELETED
        if operation is GemOperation.DELETE
        else EntityRecordLifecycleState.ACTIVE
    )
    return Consumer.create(
        consumer_id=existing_id,
        account_number=account_number,
        full_name=full_name,
        consumer_type=parse_consumer_type(fields.get("consumer_type")),
        email=optional_non_empty_str(fields.get("email")),
        phone=optional_non_empty_str(fields.get("phone")),
        billing_cycle=optional_non_empty_str(fields.get("billing_cycle")),
        tariff_category=optional_non_empty_str(fields.get("tariff_category")),
        sanctioned_load_kw=load_res.unwrap() if load_res.is_ok else None,
        lifecycle_status=parse_consumer_lifecycle(
            fields.get("lifecycle_status") or fields.get("status"), op=operation
        ),
        is_life_support=bool(fields.get("is_life_support", False)),
        is_critical_infrastructure=bool(fields.get("is_critical_infrastructure", False)),
        group_id=group_id,
        external_entity_id=external_entity_id,
        is_primary=is_primary,
        record_lifecycle_state=rec_state,
        vendor_attributes=vendor_attrs,
        source_connection_id=connection_id,
        source_event_id=source_event_id,
        updated_at_utc=now_utc,
    )


def _serialize_consumer_row(
    record: SyncableEntityRecord, masked: bool, maskers: PiiMaskers | None
) -> EntityAppRowDto:
    f = record.sync_fields
    raw_name = str(f.get("full_name") or "")
    raw_email = optional_non_empty_str(f.get("email"))
    raw_phone = optional_non_empty_str(f.get("phone"))
    if masked:
        name_val = maskers.mask_name(raw_name) if maskers else "***"
        email_val = maskers.mask_email(raw_email) if maskers else ("***" if raw_email else None)
        phone_val = maskers.mask_phone(raw_phone) if maskers else ("***" if raw_phone else None)
    else:
        name_val, email_val, phone_val = raw_name, raw_email, raw_phone
    fields: dict[str, str | None] = {
        "account_number": record.natural_key,
        "full_name": name_val,
        "consumer_type": optional_non_empty_str(f.get("consumer_type")),
        "email": email_val,
        "phone": phone_val,
        "billing_cycle": optional_non_empty_str(f.get("billing_cycle")),
        "tariff_category": optional_non_empty_str(f.get("tariff_category")),
        "sanctioned_load_kw": optional_non_empty_str(f.get("sanctioned_load_kw")),
        "lifecycle_status": record.lifecycle_status,
    }
    return EntityAppRowDto.from_record(record, fields)


class ConsumerSyncAdapter(RepositorySyncAdapter[Consumer]):
    """Declarative Consumer adapter backed by Root-1 RepositorySyncAdapter."""

    def __init__(self, consumer_repo: ConsumerRepositoryPort) -> None:
        async def _find_group_id(natural_key: str) -> str | None:
            existing = await consumer_repo.get_by_account_number(natural_key)
            return existing.group_id if existing is not None else None

        def _build_in(
            cmd: EntityCrudInboundCommand,
            group_id: str,
            now_utc: datetime | None,
            existing_id: str | None,
        ) -> Result[Consumer, DomainError]:
            return build_consumer(
                account_number=cmd.natural_key,
                fields=cmd.payload,
                operation=cmd.operation,
                group_id=group_id,
                connection_id=cmd.connection_id,
                external_entity_id=cmd.external_id,
                is_primary=cmd.is_primary,
                source_event_id=cmd.source_event_id,
                existing_id=existing_id,
                now_utc=now_utc,
                require_name=True,
            )

        def _build_out(
            intent: EntitySyncOutboundIntent,
            target_external_id: str,
            existing_id: str | None,
            now_utc: datetime,
        ) -> Result[Consumer, DomainError]:
            acct = (
                optional_non_empty_str(intent.canonical_fields.get("account_number"))
                or intent.natural_key
                or intent.group_id
            )
            return build_consumer(
                account_number=acct,
                fields=intent.canonical_fields,
                operation=intent.operation,
                group_id=intent.group_id,
                connection_id=intent.target_connection_id,
                external_entity_id=target_external_id,
                is_primary=False,
                source_event_id=intent.intent_id,
                existing_id=existing_id,
                now_utc=now_utc,
                require_name=False,
            )

        super().__init__(
            entity_type=EnergyEntity.CONSUMER.value,
            natural_key_field="account_number",
            all_sync_fields=ALL_CONSUMER_SYNC_FIELDS,
            outbound_endpoints=CONSUMER_OUTBOUND_ENDPOINTS,
            repo=consumer_repo,
            find_group_id=_find_group_id,
            to_record=consumer_to_sync_record,
            to_sync_fields=Consumer.to_sync_field_map,
            build_inbound=_build_in,
            build_outbound=_build_out,
            persist=consumer_repo.upsert,
            contains_pii=True,
            serialize_row_fn=_serialize_consumer_row,
        )


def build_consumer_sync_adapter(db_provider: SessionProviderPort) -> ConsumerSyncAdapter:
    """Declarative syncable_entity_factory for Energy Consumer 2-way CRUD sync."""
    return ConsumerSyncAdapter(DatabaseProviderConsumerRepository(db_provider))


__all__ = [
    "ALL_CONSUMER_SYNC_FIELDS",
    "CONSUMER_OUTBOUND_ENDPOINTS",
    "ConsumerSyncAdapter",
    "build_consumer",
    "build_consumer_sync_adapter",
    "consumer_to_sync_record",
]

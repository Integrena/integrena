"""Consumer (Customer / Billing Account) entity record ingestor writing into consumers."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation

from energy.domain.models import (
    Consumer,
    ConsumerLifecycleStatus,
    ConsumerRecordLifecycleState,
    ConsumerRepositoryPort,
    ConsumerType,
    EnergyEntity,
)
from energy.mappers.ingestors.base import (
    EntityRecordIngestorPort,
    IngestedRecordRef,
    first_non_empty_str,
    first_present_value,
    parse_optional_datetime_result,
    parse_strenum_result,
    str_or_none,
)
from seedwork import DomainError, JsonDict, JsonValue, Result, ValidationError


def _parse_optional_decimal(
    raw: JsonValue, *, field_name: str
) -> Result[Decimal | None, DomainError]:
    if raw is None or raw == "":
        return Result.ok(None)
    if isinstance(raw, bool) or not isinstance(raw, (int, float, str)):
        return Result.fail(
            ValidationError(
                code="INVALID_DECIMAL_FIELD",
                message=f"{field_name} must be a valid decimal number.",
                remediation_hint=f"Provide a numeric {field_name} value.",
            )
        )
    try:
        return Result.ok(Decimal(str(raw)))
    except InvalidOperation:
        return Result.fail(
            ValidationError(
                code="INVALID_DECIMAL_FIELD",
                message=f"{field_name} must be a valid decimal number.",
                remediation_hint=f"Provide a numeric {field_name} value.",
            )
        )


def _extract_vendor_attributes(record: JsonDict) -> dict[str, JsonValue] | None:
    raw = record.get("vendor_attributes")
    if isinstance(raw, dict):
        return dict(raw)
    return None


class ConsumerRecordIngestor(EntityRecordIngestorPort):
    """Normalizes incoming CIS customer payloads and upserts consumers."""

    def __init__(self, consumer_repo: ConsumerRepositoryPort) -> None:
        self._consumers = consumer_repo

    @property
    def entity_type(self) -> EnergyEntity:
        return EnergyEntity.CONSUMER

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[IngestedRecordRef, DomainError]:
        _ = correlation_id
        account_number = str_or_none(record.get("account_number"))
        full_name = first_non_empty_str(record, "full_name", "customer_name")
        if account_number is None or full_name is None:
            return Result.fail(
                ValidationError(
                    code="MISSING_CONSUMER_KEYS",
                    message="Consumer record requires non-empty account_number and full_name.",
                    remediation_hint="Include account_number and full_name fields in CIS Consumer sync payloads.",
                )
            )
        effective_res = parse_optional_datetime_result(
            record.get("effective_from_utc"),
            field_name="effective_from_utc",
        )
        if effective_res.is_err:
            return Result.fail(effective_res.unwrap_err())
        ctype_res = parse_strenum_result(
            record.get("consumer_type"),
            ConsumerType,
            ConsumerType.RESIDENTIAL,
            field_name="consumer_type",
        )
        if ctype_res.is_err:
            return Result.fail(ctype_res.unwrap_err())
        raw_status = first_present_value(record, "lifecycle_status", "status")
        status_res = parse_strenum_result(
            raw_status,
            ConsumerLifecycleStatus,
            ConsumerLifecycleStatus.ACTIVE,
            field_name="lifecycle_status",
        )
        if status_res.is_err:
            return Result.fail(status_res.unwrap_err())
        load_res = _parse_optional_decimal(
            record.get("sanctioned_load_kw"),
            field_name="sanctioned_load_kw",
        )
        if load_res.is_err:
            return Result.fail(load_res.unwrap_err())
        record_state_res = parse_strenum_result(
            record.get("record_lifecycle_state"),
            ConsumerRecordLifecycleState,
            ConsumerRecordLifecycleState.ACTIVE,
            field_name="record_lifecycle_state",
        )
        if record_state_res.is_err:
            return Result.fail(record_state_res.unwrap_err())
        raw_is_primary = record.get("is_primary")
        is_primary = raw_is_primary if isinstance(raw_is_primary, bool) else True
        external_entity_id = first_non_empty_str(
            record, "external_entity_id", "external_id", "bp_number"
        )
        consumer_res = Consumer.create(
            account_number=account_number,
            full_name=full_name,
            consumer_type=ctype_res.unwrap(),
            email=str_or_none(record.get("email")),
            phone=str_or_none(record.get("phone")),
            billing_cycle=str_or_none(record.get("billing_cycle")),
            tariff_category=str_or_none(record.get("tariff_category")),
            sanctioned_load_kw=load_res.unwrap(),
            lifecycle_status=status_res.unwrap(),
            effective_from_utc=effective_res.unwrap(),
            group_id=str_or_none(record.get("group_id")),
            external_entity_id=external_entity_id,
            is_primary=is_primary,
            record_lifecycle_state=record_state_res.unwrap(),
            vendor_attributes=_extract_vendor_attributes(record),
            source_connection_id=source_connection_id,
            source_event_id=source_event_id,
            updated_at_utc=now_utc,
        )
        if consumer_res.is_err:
            return Result.fail(consumer_res.unwrap_err())
        save_res = await self._consumers.upsert(consumer_res.unwrap())
        if save_res.is_err:
            return Result.fail(save_res.unwrap_err())
        saved = save_res.unwrap()
        return Result.ok(
            IngestedRecordRef(
                entity_key=EnergyEntity.CONSUMER.explorer_key,
                record_id=saved.id,
                display_key=saved.account_number,
                secondary_key=saved.consumer_type.value,
                summary=saved.billing_cycle or saved.consumer_type.value,
                status=saved.lifecycle_status.value,
            )
        )


__all__ = ["ConsumerRecordIngestor"]

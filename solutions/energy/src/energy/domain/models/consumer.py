"""Pure IEC 61968 CIM Consumer (Customer / Billing Account) domain model (per-app canonical)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from types import MappingProxyType

from energy.domain.models.ids import EnergyIdPrefix
from seedwork import (
    DomainError,
    JsonValue,
    ReadOnlyJsonValue,
    Result,
    ValidationError,
    freeze_json_mapping,
    generate_id,
)
from seedwork.validation import normalize_optional_utc

_EMPTY_ATTRS: Mapping[str, ReadOnlyJsonValue] = MappingProxyType({})


class ConsumerType(StrEnum):
    """Utility customer account classification."""

    RESIDENTIAL = "RESIDENTIAL"
    COMMERCIAL = "COMMERCIAL"
    INDUSTRIAL = "INDUSTRIAL"
    MUNICIPAL = "MUNICIPAL"


class ConsumerLifecycleStatus(StrEnum):
    """Operational utility lifecycle state of a Consumer account (Indian DISCOM & global)."""

    PENDING = "PENDING"
    ACTIVE = "ACTIVE"
    TEMP_DISCONNECTED = "TEMP_DISCONNECTED"
    PERMANENT_DISCONNECTED = "PERMANENT_DISCONNECTED"
    SUSPENDED = "SUSPENDED"
    CLOSED = "CLOSED"


class ConsumerRecordLifecycleState(StrEnum):
    """CRUD tombstone state for a per-app Consumer canonical row."""

    ACTIVE = "ACTIVE"
    DELETED = "DELETED"
    ARCHIVED = "ARCHIVED"


def _clean_opt(val: str | None) -> str | None:
    return val.strip() if val and val.strip() else None


@dataclass(frozen=True)
class Consumer:
    """Standardized per-app utility Consumer record linked across apps by ``group_id``."""

    id: str
    account_number: str
    full_name: str
    consumer_type: ConsumerType = ConsumerType.RESIDENTIAL
    email: str | None = None
    phone: str | None = None
    billing_cycle: str | None = None
    tariff_category: str | None = None
    sanctioned_load_kw: Decimal | None = None
    lifecycle_status: ConsumerLifecycleStatus = ConsumerLifecycleStatus.ACTIVE
    is_life_support: bool = False
    is_critical_infrastructure: bool = False
    effective_from_utc: datetime | None = None
    group_id: str | None = None
    external_entity_id: str | None = None
    is_primary: bool = True
    record_lifecycle_state: ConsumerRecordLifecycleState = ConsumerRecordLifecycleState.ACTIVE
    vendor_attributes: Mapping[str, ReadOnlyJsonValue] = field(default_factory=lambda: _EMPTY_ATTRS)
    source_connection_id: str | None = None
    source_event_id: str | None = None
    updated_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        account_number: str,
        full_name: str,
        consumer_type: ConsumerType = ConsumerType.RESIDENTIAL,
        email: str | None = None,
        phone: str | None = None,
        billing_cycle: str | None = None,
        tariff_category: str | None = None,
        sanctioned_load_kw: Decimal | None = None,
        lifecycle_status: ConsumerLifecycleStatus = ConsumerLifecycleStatus.ACTIVE,
        is_life_support: bool = False,
        is_critical_infrastructure: bool = False,
        effective_from_utc: datetime | None = None,
        group_id: str | None = None,
        external_entity_id: str | None = None,
        is_primary: bool = True,
        record_lifecycle_state: ConsumerRecordLifecycleState = ConsumerRecordLifecycleState.ACTIVE,
        vendor_attributes: Mapping[str, JsonValue] | Mapping[str, ReadOnlyJsonValue] | None = None,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
        updated_at_utc: datetime | None = None,
        consumer_id: str | None = None,
    ) -> Result[Consumer, DomainError]:
        clean_account = account_number.strip()
        if not clean_account:
            return Result.fail(
                ValidationError(
                    code="INVALID_ACCOUNT_NUMBER",
                    message="account_number must be non-empty.",
                    remediation_hint="Provide a non-blank consumer account / CA number.",
                )
            )
        clean_name = full_name.strip()
        if not clean_name:
            return Result.fail(
                ValidationError(
                    code="INVALID_CONSUMER_NAME",
                    message="full_name must be non-empty.",
                    remediation_hint="Provide a non-blank consumer display name.",
                )
            )
        clean_email = _clean_opt(email)
        if clean_email is not None:
            local_part, sep, domain_part = clean_email.partition("@")
            if (
                not sep
                or not local_part
                or not domain_part
                or "." not in domain_part
                or any(ch.isspace() for ch in clean_email)
            ):
                return Result.fail(
                    ValidationError(
                        code="INVALID_CONSUMER_EMAIL",
                        message="Consumer email field is malformed.",
                        remediation_hint="Verify email format in customer master data.",
                    )
                )
        if sanctioned_load_kw is not None and sanctioned_load_kw < Decimal("0"):
            return Result.fail(
                ValidationError(
                    code="INVALID_SANCTIONED_LOAD",
                    message="sanctioned_load_kw cannot be negative.",
                    remediation_hint="Provide a non-negative sanctioned load in kW.",
                )
            )
        utc_eff: datetime | None = None
        if effective_from_utc is not None:
            eff_res = normalize_optional_utc(effective_from_utc, field_name="effective_from_utc")
            if eff_res.is_err:
                return Result.fail(eff_res.unwrap_err())
            utc_eff = eff_res.unwrap()
        upd_res = normalize_optional_utc(updated_at_utc, field_name="updated_at_utc")
        if upd_res.is_err:
            return Result.fail(upd_res.unwrap_err())
        frozen_attrs = freeze_json_mapping(vendor_attributes) if vendor_attributes else _EMPTY_ATTRS
        return Result.ok(
            cls(
                id=_clean_opt(consumer_id) or generate_id(EnergyIdPrefix.CONSUMER),
                account_number=clean_account,
                full_name=clean_name,
                consumer_type=consumer_type,
                email=clean_email,
                phone=_clean_opt(phone),
                billing_cycle=_clean_opt(billing_cycle),
                tariff_category=_clean_opt(tariff_category),
                sanctioned_load_kw=sanctioned_load_kw,
                lifecycle_status=lifecycle_status,
                is_life_support=is_life_support,
                is_critical_infrastructure=is_critical_infrastructure,
                effective_from_utc=utc_eff,
                group_id=_clean_opt(group_id),
                external_entity_id=_clean_opt(external_entity_id),
                is_primary=is_primary,
                record_lifecycle_state=record_lifecycle_state,
                vendor_attributes=frozen_attrs,
                source_connection_id=_clean_opt(source_connection_id),
                source_event_id=_clean_opt(source_event_id),
                updated_at_utc=upd_res.unwrap(),
            )
        )

    def to_sync_field_map(self) -> dict[str, JsonValue]:
        """Return normalized canonical fields used for route-projected hashing and 2-way diffing."""
        return {
            "account_number": self.account_number,
            "full_name": self.full_name,
            "consumer_type": self.consumer_type.value,
            "email": self.email,
            "phone": self.phone,
            "billing_cycle": self.billing_cycle,
            "tariff_category": self.tariff_category,
            "sanctioned_load_kw": (
                str(self.sanctioned_load_kw) if self.sanctioned_load_kw is not None else None
            ),
            "lifecycle_status": self.lifecycle_status.value,
            "is_life_support": self.is_life_support,
            "is_critical_infrastructure": self.is_critical_infrastructure,
        }


__all__ = [
    "Consumer",
    "ConsumerLifecycleStatus",
    "ConsumerRecordLifecycleState",
    "ConsumerType",
]

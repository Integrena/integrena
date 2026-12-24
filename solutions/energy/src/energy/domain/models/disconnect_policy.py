"""DB-configurable DisconnectPolicy domain model and DisconnectReasonCode enum."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Final
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from energy.domain.models._disconnect_policy_parser import parse_disconnect_policy_config
from energy.domain.models.calendar_event import (
    POLICY_KEY_RE,
    HappyHourBlackout,
    validate_hhmm,
)
from energy.domain.models.ids import EnergyIdPrefix
from seedwork import DomainError, JsonDict, JsonValue, Result, ValidationError, generate_id
from seedwork.validation import normalize_optional_utc

MAX_COMMAND_TTL_MINUTES: Final[int] = 43200
MAX_COMMANDS_PER_HES_PER_MIN: Final[int] = 100000


class DisconnectReasonCode(StrEnum):
    """Deterministic regulatory, safety, billing, and HES outcome codes for remote disconnect."""

    ALLOWED_NOW = "ALLOWED_NOW"
    OUTSIDE_ALLOWED_WINDOW = "OUTSIDE_ALLOWED_WINDOW"
    WEEKEND_BLOCKED = "WEEKEND_BLOCKED"
    HAPPY_HOUR_BLACKOUT = "HAPPY_HOUR_BLACKOUT"
    PUBLIC_HOLIDAY_BLOCKED = "PUBLIC_HOLIDAY_BLOCKED"
    DAY_BEFORE_HOLIDAY_BLOCKED = "DAY_BEFORE_HOLIDAY_BLOCKED"
    MORATORIUM_BLOCKED = "MORATORIUM_BLOCKED"
    EXPIRED_BEFORE_WINDOW = "EXPIRED_BEFORE_WINDOW"
    ELIGIBLE = "ELIGIBLE"
    BLOCKED_LIFE_SUPPORT = "BLOCKED_LIFE_SUPPORT"
    BLOCKED_CRITICAL_CONSUMER = "BLOCKED_CRITICAL_CONSUMER"
    BLOCKED_FEEDER_MORATORIUM = "BLOCKED_FEEDER_MORATORIUM"
    BLOCKED_ACTIVE_DISPUTE = "BLOCKED_ACTIVE_DISPUTE"
    SKIPPED_PAYMENT_RECEIVED = "SKIPPED_PAYMENT_RECEIVED"
    SKIPPED_ALREADY_DISCONNECTED = "SKIPPED_ALREADY_DISCONNECTED"
    SKIPPED_METER_NOT_ENERGIZED = "SKIPPED_METER_NOT_ENERGIZED"
    BLOCKED_ACTIVE_OUTAGE = "BLOCKED_ACTIVE_OUTAGE"
    FAILED_CIS_UNAVAILABLE = "FAILED_CIS_UNAVAILABLE"
    FAILED_NO_HES_BINDING = "FAILED_NO_HES_BINDING"
    REJECTED_NO_DISCONNECT_RELAY = "REJECTED_NO_DISCONNECT_RELAY"
    HES_DISCONNECTED = "HES_DISCONNECTED"
    FAILED_RELAY_FAULT = "FAILED_RELAY_FAULT"
    FAILED_COMM_ERROR = "FAILED_COMM_ERROR"
    EXPIRED_AWAITING_HES = "EXPIRED_AWAITING_HES"
    CANCELLED_BY_OPERATOR = "CANCELLED_BY_OPERATOR"


@dataclass(frozen=True)
class DisconnectPolicy:
    """DB-configurable utility rules governing credit-driven remote meter disconnection."""

    id: str
    policy_key: str
    iana_timezone: str
    allowed_weekdays: tuple[int, ...] = (0, 1, 2, 3, 4)
    allowed_window_start_local: str = "09:00"
    allowed_window_end_local: str = "16:00"
    friday_cutoff_local: str | None = "13:00"
    happy_hour_blackouts: tuple[HappyHourBlackout, ...] = ()
    block_holidays: bool = True
    block_day_before_holiday: bool = True
    block_moratoriums: bool = True
    require_payment_recheck: bool = True
    block_life_support: bool = True
    block_critical_consumers: bool = True
    block_active_dispute: bool = True
    block_active_outage: bool = True
    default_command_ttl_minutes: int = 240
    cancel_hes_on_expiry: bool = True
    max_commands_per_hes_per_min: int = 500
    updated_by: str = "SYSTEM"
    updated_at_utc: datetime = field(default_factory=lambda: datetime.now(UTC))

    @classmethod
    def create(
        cls,
        *,
        policy_key: str = "credit_disconnect_default",
        iana_timezone: str = "Asia/Kolkata",
        allowed_weekdays: Sequence[int] = (0, 1, 2, 3, 4),
        allowed_window_start_local: str = "09:00",
        allowed_window_end_local: str = "16:00",
        friday_cutoff_local: str | None = "13:00",
        happy_hour_blackouts: Sequence[HappyHourBlackout] = (),
        block_holidays: bool = True,
        block_day_before_holiday: bool = True,
        block_moratoriums: bool = True,
        require_payment_recheck: bool = True,
        block_life_support: bool = True,
        block_critical_consumers: bool = True,
        block_active_dispute: bool = True,
        block_active_outage: bool = True,
        default_command_ttl_minutes: int = 240,
        cancel_hes_on_expiry: bool = True,
        max_commands_per_hes_per_min: int = 500,
        updated_by: str = "SYSTEM",
        now_utc: datetime | None = None,
        policy_id: str | None = None,
    ) -> Result[DisconnectPolicy, DomainError]:
        clean_key = policy_key.strip().lower()
        if not POLICY_KEY_RE.match(clean_key):
            return Result.fail(
                ValidationError(
                    code="INVALID_POLICY_KEY",
                    message=f"policy_key '{policy_key}' must be 2-63 lowercase alphanumeric/hyphen/underscore chars.",
                    remediation_hint="Use a key like 'credit_disconnect_default'.",
                )
            )
        clean_tz = iana_timezone.strip()
        try:
            ZoneInfo(clean_tz)
        except (ZoneInfoNotFoundError, ValueError):
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMEZONE",
                    message=f"Unknown IANA timezone '{iana_timezone}'.",
                    remediation_hint="Provide a valid IANA timezone (e.g. 'Asia/Kolkata' or 'America/Chicago').",
                )
            )
        raw_days = list(allowed_weekdays)
        if not raw_days or any(isinstance(d, bool) or d < 0 or d > 6 for d in raw_days):
            return Result.fail(
                ValidationError(
                    code="INVALID_ALLOWED_WEEKDAYS",
                    message="allowed_weekdays must contain one or more weekday integers in 0..6 (0=Mon..6=Sun).",
                    remediation_hint="Specify weekdays such as [0, 1, 2, 3, 4] for Monday through Friday.",
                )
            )
        deduped_days = tuple(sorted(set(raw_days)))
        start_res = validate_hhmm(
            allowed_window_start_local,
            field_name="allowed_window_start_local",
        )
        if start_res.is_err:
            return Result.fail(start_res.unwrap_err())
        end_res = validate_hhmm(
            allowed_window_end_local,
            field_name="allowed_window_end_local",
        )
        if end_res.is_err:
            return Result.fail(end_res.unwrap_err())
        clean_start = start_res.unwrap()
        clean_end = end_res.unwrap()
        if clean_end <= clean_start:
            return Result.fail(
                ValidationError(
                    code="INVALID_ALLOWED_WINDOW",
                    message=(
                        f"allowed_window_end_local ('{clean_end}') must be strictly after "
                        f"allowed_window_start_local ('{clean_start}')."
                    ),
                    remediation_hint="Configure a valid daytime disconnect window (e.g. 09:00 to 16:00).",
                )
            )
        clean_friday: str | None = None
        if friday_cutoff_local is not None and friday_cutoff_local.strip():
            fri_res = validate_hhmm(friday_cutoff_local, field_name="friday_cutoff_local")
            if fri_res.is_err:
                return Result.fail(fri_res.unwrap_err())
            clean_friday = fri_res.unwrap()
            if clean_friday <= clean_start or clean_friday > clean_end:
                return Result.fail(
                    ValidationError(
                        code="INVALID_FRIDAY_CUTOFF",
                        message=(
                            f"friday_cutoff_local ('{clean_friday}') must be within "
                            f"({clean_start}, {clean_end}]."
                        ),
                        remediation_hint="Set friday_cutoff_local after window start and at/before window end.",
                    )
                )
        if (
            isinstance(default_command_ttl_minutes, bool)
            or default_command_ttl_minutes < 1
            or default_command_ttl_minutes > MAX_COMMAND_TTL_MINUTES
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_COMMAND_TTL",
                    message=(
                        f"default_command_ttl_minutes must be between 1 and "
                        f"{MAX_COMMAND_TTL_MINUTES}."
                    ),
                    remediation_hint="Provide a valid TTL in minutes (e.g. 240 for 4 hours).",
                )
            )
        if (
            isinstance(max_commands_per_hes_per_min, bool)
            or max_commands_per_hes_per_min < 1
            or max_commands_per_hes_per_min > MAX_COMMANDS_PER_HES_PER_MIN
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_HES_RATE_LIMIT",
                    message=(
                        f"max_commands_per_hes_per_min must be between 1 and "
                        f"{MAX_COMMANDS_PER_HES_PER_MIN}."
                    ),
                    remediation_hint="Provide a valid per-HES rate limit (e.g. 500).",
                )
            )
        ts_res = normalize_optional_utc(now_utc, field_name="now_utc")
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        ts = ts_res.unwrap() or datetime.now(UTC)
        resolved_id = (
            policy_id.strip() if policy_id and policy_id.strip() else None
        ) or generate_id(EnergyIdPrefix.POLICY)
        return Result.ok(
            cls(
                id=resolved_id,
                policy_key=clean_key,
                iana_timezone=clean_tz,
                allowed_weekdays=deduped_days,
                allowed_window_start_local=clean_start,
                allowed_window_end_local=clean_end,
                friday_cutoff_local=clean_friday,
                happy_hour_blackouts=tuple(happy_hour_blackouts),
                block_holidays=block_holidays,
                block_day_before_holiday=block_day_before_holiday,
                block_moratoriums=block_moratoriums,
                require_payment_recheck=require_payment_recheck,
                block_life_support=block_life_support,
                block_critical_consumers=block_critical_consumers,
                block_active_dispute=block_active_dispute,
                block_active_outage=block_active_outage,
                default_command_ttl_minutes=default_command_ttl_minutes,
                cancel_hes_on_expiry=cancel_hes_on_expiry,
                max_commands_per_hes_per_min=max_commands_per_hes_per_min,
                updated_by=updated_by.strip() or "SYSTEM",
                updated_at_utc=ts,
            )
        )

    def to_config_dict(self) -> JsonDict:
        """Serialize typed policy rules to a validated JSONB dictionary for platform/policies."""
        blackouts: list[JsonValue] = [
            {"start_local": hh.start_local, "end_local": hh.end_local, "label": hh.label}
            for hh in self.happy_hour_blackouts
        ]
        weekdays: list[JsonValue] = list(self.allowed_weekdays)
        return {
            "iana_timezone": self.iana_timezone,
            "allowed_weekdays": weekdays,
            "allowed_window_start_local": self.allowed_window_start_local,
            "allowed_window_end_local": self.allowed_window_end_local,
            "friday_cutoff_local": self.friday_cutoff_local,
            "happy_hour_blackouts": blackouts,
            "block_holidays": self.block_holidays,
            "block_day_before_holiday": self.block_day_before_holiday,
            "block_moratoriums": self.block_moratoriums,
            "require_payment_recheck": self.require_payment_recheck,
            "block_life_support": self.block_life_support,
            "block_critical_consumers": self.block_critical_consumers,
            "block_active_dispute": self.block_active_dispute,
            "block_active_outage": self.block_active_outage,
            "default_command_ttl_minutes": self.default_command_ttl_minutes,
            "cancel_hes_on_expiry": self.cancel_hes_on_expiry,
            "max_commands_per_hes_per_min": self.max_commands_per_hes_per_min,
        }

    @classmethod
    def from_config_dict(
        cls,
        config: JsonDict,
        *,
        policy_key: str = "credit_disconnect_default",
        policy_id: str | None = None,
        updated_by: str = "SYSTEM",
        now_utc: datetime | None = None,
    ) -> Result[DisconnectPolicy, DomainError]:
        """Parse and strictly validate a generic policy config_json into a DisconnectPolicy."""
        parsed = parse_disconnect_policy_config(config)
        if parsed.is_err:
            return Result.fail(parsed.unwrap_err())
        (
            raw_tz,
            weekdays_ints,
            raw_start,
            raw_end,
            raw_fri,
            parsed_hh,
            raw_ttl,
            raw_rate,
            bool_fields,
        ) = parsed.unwrap()
        return cls.create(
            policy_key=policy_key,
            iana_timezone=raw_tz,
            allowed_weekdays=weekdays_ints,
            allowed_window_start_local=raw_start,
            allowed_window_end_local=raw_end,
            friday_cutoff_local=raw_fri,
            happy_hour_blackouts=parsed_hh,
            block_holidays=bool_fields["block_holidays"],
            block_day_before_holiday=bool_fields["block_day_before_holiday"],
            block_moratoriums=bool_fields["block_moratoriums"],
            require_payment_recheck=bool_fields["require_payment_recheck"],
            block_life_support=bool_fields["block_life_support"],
            block_critical_consumers=bool_fields["block_critical_consumers"],
            block_active_dispute=bool_fields["block_active_dispute"],
            block_active_outage=bool_fields["block_active_outage"],
            default_command_ttl_minutes=raw_ttl,
            cancel_hes_on_expiry=bool_fields["cancel_hes_on_expiry"],
            max_commands_per_hes_per_min=raw_rate,
            updated_by=updated_by,
            now_utc=now_utc,
            policy_id=policy_id,
        )

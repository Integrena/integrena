"""Config-dict parser for DisconnectPolicy JSONB payloads."""

from __future__ import annotations

from typing import Final

from energy.domain.models.calendar_event import HappyHourBlackout, parse_bool_field
from seedwork import DomainError, JsonDict, Result, ValidationError

DISCONNECT_POLICY_CONFIG_KEYS: Final[frozenset[str]] = frozenset(
    {
        "iana_timezone",
        "allowed_weekdays",
        "allowed_window_start_local",
        "allowed_window_end_local",
        "friday_cutoff_local",
        "happy_hour_blackouts",
        "block_holidays",
        "block_day_before_holiday",
        "block_moratoriums",
        "require_payment_recheck",
        "block_life_support",
        "block_critical_consumers",
        "block_active_dispute",
        "block_active_outage",
        "default_command_ttl_minutes",
        "cancel_hes_on_expiry",
        "max_commands_per_hes_per_min",
    }
)

_BOOL_KEYS: Final[tuple[str, ...]] = (
    "block_holidays",
    "block_day_before_holiday",
    "block_moratoriums",
    "require_payment_recheck",
    "block_life_support",
    "block_critical_consumers",
    "block_active_dispute",
    "block_active_outage",
    "cancel_hes_on_expiry",
)


def parse_disconnect_policy_config(
    config: JsonDict,
) -> Result[
    tuple[
        str,
        list[int],
        str,
        str,
        str | None,
        tuple[HappyHourBlackout, ...],
        int,
        int,
        dict[str, bool],
    ],
    DomainError,
]:
    """Validate and extract typed DisconnectPolicy fields from a generic JSONB dict."""
    unknown_keys = sorted(set(config.keys()) - DISCONNECT_POLICY_CONFIG_KEYS)
    if unknown_keys:
        return Result.fail(
            ValidationError(
                code="UNKNOWN_POLICY_CONFIG_KEYS",
                message=f"Unknown remote disconnect policy fields: {', '.join(unknown_keys)}.",
                remediation_hint="Remove unrecognized configuration keys and match the policy schema.",
            )
        )
    raw_tz = config.get("iana_timezone", "Asia/Kolkata")
    if not isinstance(raw_tz, str):
        return Result.fail(
            ValidationError(
                code="INVALID_TIMEZONE",
                message="iana_timezone must be a string.",
                remediation_hint="Provide a valid IANA timezone such as 'Asia/Kolkata'.",
            )
        )
    raw_days = config.get("allowed_weekdays", [0, 1, 2, 3, 4])
    if not isinstance(raw_days, list) or not all(
        isinstance(d, int) and not isinstance(d, bool) for d in raw_days
    ):
        return Result.fail(
            ValidationError(
                code="INVALID_ALLOWED_WEEKDAYS",
                message="allowed_weekdays must be a non-empty list of integers 0..6.",
                remediation_hint="Use 0=Mon through 6=Sun.",
            )
        )
    weekdays_ints: list[int] = [d for d in raw_days if isinstance(d, int)]

    raw_start = config.get("allowed_window_start_local", "09:00")
    raw_end = config.get("allowed_window_end_local", "16:00")
    raw_fri = config.get("friday_cutoff_local", "13:00")
    if not isinstance(raw_start, str) or not isinstance(raw_end, str):
        return Result.fail(
            ValidationError(
                code="INVALID_LOCAL_TIME",
                message="allowed_window_start_local and allowed_window_end_local must be strings.",
                remediation_hint="Use 24-hour 'HH:MM' format.",
            )
        )
    if raw_fri is not None and not isinstance(raw_fri, str):
        return Result.fail(
            ValidationError(
                code="INVALID_LOCAL_TIME",
                message="friday_cutoff_local must be a string or null.",
                remediation_hint="Use 24-hour 'HH:MM' format or null.",
            )
        )

    raw_hh = config.get("happy_hour_blackouts", [])
    if not isinstance(raw_hh, list):
        return Result.fail(
            ValidationError(
                code="INVALID_HAPPY_HOUR_WINDOW",
                message="happy_hour_blackouts must be a list of interval objects.",
                remediation_hint="Provide [{start_local, end_local, label}, ...].",
            )
        )
    parsed_hh: list[HappyHourBlackout] = []
    for idx, item in enumerate(raw_hh):
        if not isinstance(item, dict):
            return Result.fail(
                ValidationError(
                    code="INVALID_HAPPY_HOUR_WINDOW",
                    message=f"happy_hour_blackouts[{idx}] must be an object.",
                    remediation_hint="Provide start_local, end_local, and label strings.",
                )
            )
        s_val = item.get("start_local")
        e_val = item.get("end_local")
        l_val = item.get("label")
        if not isinstance(s_val, str) or not isinstance(e_val, str) or not isinstance(l_val, str):
            return Result.fail(
                ValidationError(
                    code="INVALID_HAPPY_HOUR_WINDOW",
                    message=(
                        f"happy_hour_blackouts[{idx}] requires string start_local, "
                        "end_local, and label."
                    ),
                    remediation_hint="Provide start_local, end_local, and label strings.",
                )
            )
        hh_res = HappyHourBlackout.create(start_local=s_val, end_local=e_val, label=l_val)
        if hh_res.is_err:
            return Result.fail(hh_res.unwrap_err())
        parsed_hh.append(hh_res.unwrap())

    raw_ttl = config.get("default_command_ttl_minutes", 240)
    raw_rate = config.get("max_commands_per_hes_per_min", 500)
    if isinstance(raw_ttl, bool) or not isinstance(raw_ttl, int):
        return Result.fail(
            ValidationError(
                code="INVALID_COMMAND_TTL",
                message="default_command_ttl_minutes must be an integer.",
                remediation_hint="Provide a positive integer in minutes.",
            )
        )
    if isinstance(raw_rate, bool) or not isinstance(raw_rate, int):
        return Result.fail(
            ValidationError(
                code="INVALID_HES_RATE_LIMIT",
                message="max_commands_per_hes_per_min must be an integer.",
                remediation_hint="Provide a positive integer rate cap.",
            )
        )

    bool_fields: dict[str, bool] = {}
    for bool_key in _BOOL_KEYS:
        parsed_bool = parse_bool_field(config, bool_key, default=True)
        if parsed_bool.is_err:
            return Result.fail(parsed_bool.unwrap_err())
        bool_fields[bool_key] = parsed_bool.unwrap()

    return Result.ok(
        (
            raw_tz,
            weekdays_ints,
            raw_start,
            raw_end,
            raw_fri if raw_fri and raw_fri.strip() else None,
            tuple(parsed_hh),
            raw_ttl,
            raw_rate,
            bool_fields,
        )
    )

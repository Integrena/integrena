"""Happy-hour blackout window and shared disconnect policy validation helpers."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Final

from seedwork import DomainError, JsonDict, Result, ValidationError

_HHMM_RE: Final[re.Pattern[str]] = re.compile(r"^([01][0-9]|2[0-3]):[0-5][0-9]$")
POLICY_KEY_RE: Final[re.Pattern[str]] = re.compile(r"^[a-z0-9][a-z0-9_-]{1,62}$")


def parse_bool_field(
    config: JsonDict,
    key: str,
    *,
    default: bool = True,
) -> Result[bool, DomainError]:
    if key not in config:
        return Result.ok(default)
    val = config[key]
    if not isinstance(val, bool):
        return Result.fail(
            ValidationError(
                code="INVALID_POLICY_BOOLEAN",
                message=f"Policy field '{key}' must be a JSON boolean, got {type(val).__name__}.",
                remediation_hint=f"Set '{key}' to true or false.",
            )
        )
    return Result.ok(val)


def validate_hhmm(value: str, *, field_name: str) -> Result[str, DomainError]:
    cleaned = value.strip()
    if not _HHMM_RE.match(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_LOCAL_TIME",
                message=f"{field_name} must be in 24-hour 'HH:MM' format, got '{value}'.",
                remediation_hint="Use 24-hour HH:MM values such as '09:00' or '16:30'.",
            )
        )
    return Result.ok(cleaned)


@dataclass(frozen=True)
class HappyHourBlackout:
    """Explicit local-time blackout interval when remote disconnects are prohibited."""

    start_local: str
    end_local: str
    label: str

    @classmethod
    def create(
        cls,
        *,
        start_local: str,
        end_local: str,
        label: str,
    ) -> Result[HappyHourBlackout, DomainError]:
        s_res = validate_hhmm(start_local, field_name="start_local")
        if s_res.is_err:
            return Result.fail(s_res.unwrap_err())
        e_res = validate_hhmm(end_local, field_name="end_local")
        if e_res.is_err:
            return Result.fail(e_res.unwrap_err())
        clean_start = s_res.unwrap()
        clean_end = e_res.unwrap()
        if clean_end <= clean_start:
            return Result.fail(
                ValidationError(
                    code="INVALID_HAPPY_HOUR_WINDOW",
                    message=(
                        f"Happy hour end_local ('{clean_end}') must be strictly after "
                        f"start_local ('{clean_start}')."
                    ),
                    remediation_hint="Split overnight blackouts into two same-day intervals.",
                )
            )
        clean_label = label.strip()
        if not clean_label:
            return Result.fail(
                ValidationError(
                    code="INVALID_HAPPY_HOUR_LABEL",
                    message="Happy hour label must be non-empty.",
                    remediation_hint="Provide a descriptive label such as 'Peak Midday Happy Hour'.",
                )
            )
        return Result.ok(cls(start_local=clean_start, end_local=clean_end, label=clean_label))

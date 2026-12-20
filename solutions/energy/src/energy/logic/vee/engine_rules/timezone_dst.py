"""Scalar IANA timezone & DST (23h Spring-Forward / 25h Fall-Back) timestamp resolver."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from energy.entities.models import QuarantineReasonCode
from energy.logic.vee.engine_rules.policy import DstAmbiguousPolicy
from seedwork import DomainError, Result, ValidationError


@dataclass(frozen=True, slots=True)
class ResolvedTimestamp:
    """Normalized UTC instant paired with local ISO wall-clock and DST transition metadata."""

    utc: datetime
    local_iso: str
    is_dst_transition: bool
    was_ambiguous_resolved: bool


def _is_ambiguous_local_wall_clock(local_dt: datetime, tz: ZoneInfo) -> bool:
    naive = local_dt.replace(tzinfo=None)
    return (
        naive.replace(tzinfo=tz, fold=0).utcoffset() != naive.replace(tzinfo=tz, fold=1).utcoffset()
    )


def _crosses_dst_offset(utc_dt: datetime, tz: ZoneInfo, interval_minutes: int = 60) -> bool:
    prior = (utc_dt - timedelta(minutes=max(1, interval_minutes))).astimezone(tz).utcoffset()
    curr = utc_dt.astimezone(tz).utcoffset()
    return prior != curr


def resolve_timestamp(
    raw_ts: str | None,
    *,
    iana_timezone: str,
    ambiguous_policy: DstAmbiguousPolicy = DstAmbiguousPolicy.MONOTONIC_FOLD,
    ambiguous_seen_counts: dict[tuple[str, str, str], int] | None = None,
    series_key: tuple[str, str] = ("", ""),
) -> Result[ResolvedTimestamp, DomainError]:
    """Parse one ISO-8601 vendor timestamp into UTC with exact DST 23h/25h disambiguation.

    - Explicit-offset timestamps preserve their exact UTC instant and tag
      ``is_dst_transition=True`` + ``was_ambiguous_resolved=True`` when resolving a Fall-Back hour.
    - Naive local timestamps in a 23h Spring-Forward gap fail with ``INVALID_TIMESTAMP``.
    - Naive local timestamps in a 25h Fall-Back hour either resolve monotonically
      (1st -> fold=0, 2nd -> fold=1, 3rd+ -> ``AMBIGUOUS_DST_MISSING_OFFSET``) or quarantine.
    """
    if raw_ts is None or not raw_ts.strip():
        return Result.fail(
            ValidationError(
                code=QuarantineReasonCode.INVALID_TIMESTAMP.value,
                message="Missing reading timestamp.",
                remediation_hint=QuarantineReasonCode.INVALID_TIMESTAMP.remediation_hint,
            )
        )

    try:
        tz = ZoneInfo(iana_timezone)
    except ZoneInfoNotFoundError:
        return Result.fail(
            ValidationError(
                code=QuarantineReasonCode.INVALID_TIMESTAMP.value,
                message=f"Unknown IANA timezone '{iana_timezone}'.",
                remediation_hint=QuarantineReasonCode.INVALID_TIMESTAMP.remediation_hint,
            )
        )

    cleaned = raw_ts.strip()
    normalized_iso = f"{cleaned[:-1]}+00:00" if cleaned.endswith(("Z", "z")) else cleaned
    try:
        parsed = datetime.fromisoformat(normalized_iso)
    except ValueError:
        return Result.fail(
            ValidationError(
                code=QuarantineReasonCode.INVALID_TIMESTAMP.value,
                message=f"Unparseable ISO-8601 timestamp '{raw_ts}'.",
                remediation_hint=QuarantineReasonCode.INVALID_TIMESTAMP.remediation_hint,
            )
        )

    if parsed.tzinfo is not None and parsed.utcoffset() is not None:
        utc_dt = parsed.astimezone(UTC)
        local_dt = utc_dt.astimezone(tz)
        ambiguous_resolved = _is_ambiguous_local_wall_clock(local_dt, tz)
        is_dst = ambiguous_resolved or _crosses_dst_offset(utc_dt, tz)
        return Result.ok(
            ResolvedTimestamp(
                utc=utc_dt,
                local_iso=local_dt.isoformat(),
                is_dst_transition=is_dst,
                was_ambiguous_resolved=ambiguous_resolved,
            )
        )

    dt_fold0 = parsed.replace(tzinfo=tz, fold=0)
    dt_fold1 = parsed.replace(tzinfo=tz, fold=1)

    roundtrip_local = dt_fold0.astimezone(UTC).astimezone(tz).replace(tzinfo=None)
    if roundtrip_local != parsed:
        return Result.fail(
            ValidationError(
                code=QuarantineReasonCode.INVALID_TIMESTAMP.value,
                message=(
                    f"Timestamp '{raw_ts}' falls inside non-existent DST Spring-Forward gap "
                    f"for timezone '{iana_timezone}'."
                ),
                remediation_hint=QuarantineReasonCode.INVALID_TIMESTAMP.remediation_hint,
            )
        )

    is_ambiguous_fallback = dt_fold0.utcoffset() != dt_fold1.utcoffset()
    if is_ambiguous_fallback:
        if ambiguous_policy is DstAmbiguousPolicy.QUARANTINE_MISSING_OFFSET:
            return Result.fail(
                ValidationError(
                    code=QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value,
                    message=(
                        f"Ambiguous DST Fall-Back timestamp '{raw_ts}' in '{iana_timezone}' "
                        "lacks explicit UTC offset."
                    ),
                    remediation_hint=QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.remediation_hint,
                )
            )
        tracker = ambiguous_seen_counts if ambiguous_seen_counts is not None else {}
        key = (series_key[0], series_key[1], parsed.isoformat())
        seen_count = tracker.get(key, 0)
        if seen_count >= 2:
            return Result.fail(
                ValidationError(
                    code=QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.value,
                    message=(
                        f"More than two naive occurrences of ambiguous Fall-Back timestamp "
                        f"'{raw_ts}' in '{iana_timezone}'."
                    ),
                    remediation_hint=QuarantineReasonCode.AMBIGUOUS_DST_MISSING_OFFSET.remediation_hint,
                )
            )
        tracker[key] = seen_count + 1
        chosen = dt_fold0 if seen_count == 0 else dt_fold1
        utc_dt = chosen.astimezone(UTC)
        return Result.ok(
            ResolvedTimestamp(
                utc=utc_dt,
                local_iso=chosen.isoformat(),
                is_dst_transition=True,
                was_ambiguous_resolved=True,
            )
        )

    utc_dt = dt_fold0.astimezone(UTC)
    return Result.ok(
        ResolvedTimestamp(
            utc=utc_dt,
            local_iso=dt_fold0.isoformat(),
            is_dst_transition=_crosses_dst_offset(utc_dt, tz),
            was_ambiguous_resolved=False,
        )
    )

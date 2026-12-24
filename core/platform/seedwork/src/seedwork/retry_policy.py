"""Pure industry-agnostic retry-budget and hard-deadline decision math."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from seedwork.validation import require_aware_utc


def _ensure_aware_utc(ts: datetime, *, field_name: str) -> datetime:
    err = require_aware_utc(ts, field_name=field_name)
    if err is not None:
        raise ValueError(err.message)
    return ts.astimezone(UTC)


class RetryDecisionKind(StrEnum):
    """Outcome of evaluating a failed attempt against retry count and hard deadline."""

    RETRY_SCHEDULED = "RETRY_SCHEDULED"
    EXHAUSTED = "EXHAUSTED"
    EXPIRED = "EXPIRED"
    NON_RETRYABLE = "NON_RETRYABLE"


@dataclass(frozen=True)
class RetryDecision:
    """Immutable scheduling decision after an attempt failure."""

    kind: RetryDecisionKind
    attempts_used: int
    next_attempt_at_utc: datetime | None = None


def clamp_attempt_timeout(
    default_timeout_seconds: float,
    *,
    now_utc: datetime,
    expiry_at_utc: datetime | None,
) -> float | None:
    """Clamp per-attempt timeout to remaining budget before ``expiry_at_utc``.

    Returns ``None`` when ``expiry_at_utc`` has already elapsed (``now_utc >= expiry_at_utc``).
    """
    if default_timeout_seconds <= 0.0:
        raise ValueError("default_timeout_seconds must be > 0.")
    if expiry_at_utc is None:
        return default_timeout_seconds
    now_norm = _ensure_aware_utc(now_utc, field_name="now_utc")
    expiry_norm = _ensure_aware_utc(expiry_at_utc, field_name="expiry_at_utc")
    remaining = (expiry_norm - now_norm).total_seconds()
    if remaining <= 0.0:
        return None
    return min(default_timeout_seconds, remaining)


def evaluate_retry_decision(
    *,
    attempts_used: int,
    retry_count_limit: int | None,
    retry_interval_seconds: int,
    now_utc: datetime,
    expiry_at_utc: datetime | None,
    is_retryable: bool,
) -> RetryDecision:
    """Evaluate next state after one failed execution attempt.

    Semantics:
    - ``attempts_used`` is the count BEFORE this failure (0 on initial attempt).
    - ``retry_count_limit`` counts ADDITIONAL retries after the initial attempt:
      - ``int`` (e.g. ``5``): up to ``1 + 5 = 6`` total attempts; ``0`` = initial attempt only.
      - ``None`` + ``expiry_at_utc`` supplied: time-based retries until deadline.
      - ``None`` + ``expiry_at_utc is None``: effective count ``0`` (initial attempt only).
    - Hard deadline ``expiry_at_utc`` always wins if already reached or if ``now + interval >= expiry``.
    """
    next_attempts = attempts_used + 1
    now_norm = _ensure_aware_utc(now_utc, field_name="now_utc")
    expiry_norm = (
        _ensure_aware_utc(expiry_at_utc, field_name="expiry_at_utc")
        if expiry_at_utc is not None
        else None
    )

    if expiry_norm is not None and now_norm >= expiry_norm:
        return RetryDecision(kind=RetryDecisionKind.EXPIRED, attempts_used=next_attempts)

    if not is_retryable:
        return RetryDecision(kind=RetryDecisionKind.NON_RETRYABLE, attempts_used=next_attempts)

    retries_already_done = next_attempts - 1
    if retry_count_limit is not None:
        if retries_already_done >= retry_count_limit:
            return RetryDecision(kind=RetryDecisionKind.EXHAUSTED, attempts_used=next_attempts)
    elif expiry_norm is None:
        return RetryDecision(kind=RetryDecisionKind.EXHAUSTED, attempts_used=next_attempts)

    next_attempt = now_norm + timedelta(seconds=max(1, retry_interval_seconds))
    if expiry_norm is not None and next_attempt >= expiry_norm:
        return RetryDecision(kind=RetryDecisionKind.EXPIRED, attempts_used=next_attempts)

    return RetryDecision(
        kind=RetryDecisionKind.RETRY_SCHEDULED,
        attempts_used=next_attempts,
        next_attempt_at_utc=next_attempt,
    )


__all__ = [
    "RetryDecision",
    "RetryDecisionKind",
    "clamp_attempt_timeout",
    "evaluate_retry_decision",
]

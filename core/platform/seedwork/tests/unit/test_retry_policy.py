"""Pure SRP unit tests for seedwork.retry_policy retry-budget and deadline math."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from seedwork import RetryDecisionKind, clamp_attempt_timeout, evaluate_retry_decision

_T0 = datetime(2026, 6, 1, 10, 0, 0, tzinfo=UTC)


@pytest.mark.unit
def test_clamp_attempt_timeout_uses_default_without_expiry() -> None:
    assert clamp_attempt_timeout(30.0, now_utc=_T0, expiry_at_utc=None) == 30.0


@pytest.mark.unit
def test_clamp_attempt_timeout_clamps_to_remaining_window() -> None:
    expiry = _T0 + timedelta(seconds=12)
    assert clamp_attempt_timeout(30.0, now_utc=_T0, expiry_at_utc=expiry) == 12.0


@pytest.mark.unit
def test_clamp_attempt_timeout_returns_none_when_expired() -> None:
    assert clamp_attempt_timeout(30.0, now_utc=_T0, expiry_at_utc=_T0) is None


@pytest.mark.unit
def test_evaluate_retry_schedules_when_count_budget_remains() -> None:
    decision = evaluate_retry_decision(
        attempts_used=0,
        retry_count_limit=2,
        retry_interval_seconds=900,
        now_utc=_T0,
        expiry_at_utc=_T0 + timedelta(hours=2),
        is_retryable=True,
    )
    assert decision.kind is RetryDecisionKind.RETRY_SCHEDULED
    assert decision.attempts_used == 1
    assert decision.next_attempt_at_utc == _T0 + timedelta(seconds=900)


@pytest.mark.unit
def test_evaluate_retry_exhausts_when_retry_count_reached() -> None:
    decision = evaluate_retry_decision(
        attempts_used=2,
        retry_count_limit=2,
        retry_interval_seconds=900,
        now_utc=_T0,
        expiry_at_utc=None,
        is_retryable=True,
    )
    assert decision.kind is RetryDecisionKind.EXHAUSTED
    assert decision.attempts_used == 3


@pytest.mark.unit
def test_evaluate_retry_supports_time_based_retries_when_count_omitted() -> None:
    decision = evaluate_retry_decision(
        attempts_used=5,
        retry_count_limit=None,
        retry_interval_seconds=900,
        now_utc=_T0,
        expiry_at_utc=_T0 + timedelta(hours=1),
        is_retryable=True,
    )
    assert decision.kind is RetryDecisionKind.RETRY_SCHEDULED
    assert decision.attempts_used == 6


@pytest.mark.unit
def test_evaluate_retry_exhausts_immediately_when_budget_omitted() -> None:
    decision = evaluate_retry_decision(
        attempts_used=0,
        retry_count_limit=None,
        retry_interval_seconds=900,
        now_utc=_T0,
        expiry_at_utc=None,
        is_retryable=True,
    )
    assert decision.kind is RetryDecisionKind.EXHAUSTED


@pytest.mark.unit
def test_evaluate_retry_expires_when_next_attempt_exceeds_deadline() -> None:
    decision = evaluate_retry_decision(
        attempts_used=0,
        retry_count_limit=5,
        retry_interval_seconds=900,
        now_utc=_T0,
        expiry_at_utc=_T0 + timedelta(seconds=600),
        is_retryable=True,
    )
    assert decision.kind is RetryDecisionKind.EXPIRED


@pytest.mark.unit
def test_evaluate_retry_returns_non_retryable_for_terminal_errors() -> None:
    decision = evaluate_retry_decision(
        attempts_used=0,
        retry_count_limit=5,
        retry_interval_seconds=900,
        now_utc=_T0,
        expiry_at_utc=_T0 + timedelta(hours=2),
        is_retryable=False,
    )
    assert decision.kind is RetryDecisionKind.NON_RETRYABLE

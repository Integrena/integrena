"""Property-based Hypothesis tests for Layer-1 seedwork validation, hashing, and retry math."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest
from hypothesis import given
from hypothesis import strategies as st

from seedwork import (
    JsonValue,
    RetryDecisionKind,
    canonical_json_sha256,
    clamp_attempt_timeout,
    evaluate_retry_decision,
    generate_id,
    is_valid_sha256,
    normalize_optional_utc,
)

_OFFSET_MINUTES = st.integers(min_value=-12 * 60, max_value=14 * 60)
_NAIVE_DATETIMES = st.datetimes(
    min_value=datetime(2000, 1, 1),
    max_value=datetime(2040, 12, 31),
)


@pytest.mark.unit
@given(naive=_NAIVE_DATETIMES, offset_minutes=_OFFSET_MINUTES)
def test_normalize_optional_utc_converts_any_offset_to_utc(
    naive: datetime,
    offset_minutes: int,
) -> None:
    tz = timezone(timedelta(minutes=offset_minutes))
    aware = naive.replace(tzinfo=tz)
    res = normalize_optional_utc(aware, field_name="ts")
    assert res.is_ok
    normalized = res.unwrap()
    assert normalized.tzinfo is UTC
    assert normalized == aware.astimezone(UTC)


@pytest.mark.unit
@given(naive=_NAIVE_DATETIMES)
def test_normalize_optional_utc_rejects_any_naive_datetime(naive: datetime) -> None:
    res = normalize_optional_utc(naive, field_name="ts")
    assert res.is_err


@pytest.mark.unit
@given(
    pairs=st.lists(
        st.tuples(
            st.text(alphabet="abcdefghijklmnopqrstuvwxyz_", min_size=1, max_size=12),
            st.one_of(st.integers(-10_000, 10_000), st.text(max_size=20), st.booleans()),
        ),
        min_size=1,
        max_size=12,
        unique_by=lambda item: item[0],
    )
)
def test_canonical_json_sha256_is_insertion_order_invariant(
    pairs: list[tuple[str, int | str | bool]],
) -> None:
    forward: dict[str, JsonValue] = dict(pairs)
    reversed_map: dict[str, JsonValue] = dict(reversed(pairs))
    digest_a = canonical_json_sha256(forward)
    digest_b = canonical_json_sha256(reversed_map)
    assert digest_a == digest_b
    assert is_valid_sha256(digest_a)


@pytest.mark.unit
@given(
    default_timeout=st.floats(
        min_value=0.1, max_value=3600.0, allow_nan=False, allow_infinity=False
    ),
    remaining_seconds=st.integers(min_value=-600, max_value=7200),
)
def test_clamp_attempt_timeout_never_exceeds_remaining_budget(
    default_timeout: float,
    remaining_seconds: int,
) -> None:
    now = datetime(2026, 6, 15, 12, 0, 0, tzinfo=UTC)
    expiry = now + timedelta(seconds=remaining_seconds)
    clamped = clamp_attempt_timeout(default_timeout, now_utc=now, expiry_at_utc=expiry)
    if remaining_seconds <= 0:
        assert clamped is None
    else:
        assert clamped is not None
        assert 0.0 < clamped <= min(default_timeout, float(remaining_seconds)) + 1e-6


@pytest.mark.unit
@given(
    attempts_used=st.integers(min_value=0, max_value=20),
    retry_limit=st.integers(min_value=0, max_value=20),
    retry_interval=st.integers(min_value=1, max_value=600),
)
def test_evaluate_retry_decision_respects_attempt_cap(
    attempts_used: int,
    retry_limit: int,
    retry_interval: int,
) -> None:
    now = datetime(2026, 6, 15, 12, 0, 0, tzinfo=UTC)
    decision = evaluate_retry_decision(
        attempts_used=attempts_used,
        retry_count_limit=retry_limit,
        retry_interval_seconds=retry_interval,
        now_utc=now,
        expiry_at_utc=now + timedelta(hours=2),
        is_retryable=True,
    )
    if attempts_used >= retry_limit:
        assert decision.kind is RetryDecisionKind.EXHAUSTED
    else:
        assert decision.kind is RetryDecisionKind.RETRY_SCHEDULED
        assert decision.next_attempt_at_utc is not None
        assert decision.next_attempt_at_utc >= now


@pytest.mark.unit
@given(prefix=st.sampled_from(["ig_trc", "ig_evt", "ig_raw", "ig_dlv"]))
def test_generate_id_produces_unique_prefixed_ids(prefix: str) -> None:
    first = generate_id(prefix)
    second = generate_id(prefix)
    assert first.startswith(f"{prefix}_")
    assert second.startswith(f"{prefix}_")
    assert first != second

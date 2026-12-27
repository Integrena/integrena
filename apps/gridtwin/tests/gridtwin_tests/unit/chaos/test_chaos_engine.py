"""Unit tests for deterministic ChaosEngine and ChaosPolicy validation."""

from __future__ import annotations

import pytest

from gridtwin.chaos import ChaosEngine, ChaosPolicy, FaultMode


@pytest.mark.unit
def test_chaos_engine_executes_scripted_sequence_deterministically() -> None:
    policy = ChaosPolicy(
        retry_after_seconds=45,
        scripted_sequence=(
            FaultMode.RATE_LIMIT_429,
            FaultMode.UNAVAILABLE_503,
            FaultMode.VENDOR_ERROR,
            FaultMode.MALFORMED_BODY,
            FaultMode.ALLOW,
        ),
    )
    engine = ChaosEngine(policy)

    d1, d2, d3, d4, d5 = (engine.evaluate() for _ in range(5))

    assert d1.mode is FaultMode.RATE_LIMIT_429
    assert d1.http_status == 429
    assert d1.retry_after_seconds == 45
    assert d2.mode is FaultMode.UNAVAILABLE_503
    assert d2.http_status == 503
    assert d3.mode is FaultMode.VENDOR_ERROR
    assert d4.mode is FaultMode.MALFORMED_BODY
    assert d5.mode is FaultMode.ALLOW
    assert engine.total_calls == 5
    counts = engine.snapshot_counts()
    assert counts["RATE_LIMIT_429"] == 1
    assert counts["ALLOW"] == 1


@pytest.mark.unit
def test_chaos_engine_samples_all_configured_probabilistic_modes() -> None:
    engine = ChaosEngine(
        ChaosPolicy(
            seed=7,
            rate_limit_probability=0.25,
            unavailable_probability=0.25,
            vendor_error_probability=0.25,
            malformed_body_probability=0.25,
        )
    )
    seen = {engine.evaluate().mode for _ in range(40)}
    assert seen == {
        FaultMode.RATE_LIMIT_429,
        FaultMode.UNAVAILABLE_503,
        FaultMode.VENDOR_ERROR,
        FaultMode.MALFORMED_BODY,
    }


@pytest.mark.unit
def test_chaos_engine_reset_clears_counters_with_new_policy() -> None:
    engine = ChaosEngine(ChaosPolicy(scripted_sequence=(FaultMode.RATE_LIMIT_429,)))
    assert engine.evaluate().mode is FaultMode.RATE_LIMIT_429
    engine.reset(ChaosPolicy(seed=1))
    assert engine.total_calls == 0
    assert engine.evaluate().mode is FaultMode.ALLOW


@pytest.mark.unit
def test_chaos_policy_rejects_invalid_probabilities_booleans_ranges() -> None:
    with pytest.raises(ValueError, match="Chaos probability"):
        ChaosPolicy(rate_limit_probability=float("nan"))
    with pytest.raises(ValueError, match="Chaos probability"):
        ChaosPolicy(rate_limit_probability=1.5)
    with pytest.raises(ValueError, match="Sum of chaos probabilities"):
        ChaosPolicy(rate_limit_probability=0.6, unavailable_probability=0.6)
    with pytest.raises(ValueError, match="retry_after_seconds"):
        ChaosPolicy(retry_after_seconds=0)
    with pytest.raises(ValueError, match="retry_after_seconds"):
        ChaosPolicy(retry_after_seconds=True)
    with pytest.raises(ValueError, match="seed"):
        ChaosPolicy(seed=True)

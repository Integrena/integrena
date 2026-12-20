"""Unit tests for RuntimeSettings OCI worker concurrency and Arrow RAM budget knobs."""

from __future__ import annotations

import pytest

from config import RuntimeSettings


@pytest.mark.unit
def test_runtime_settings_exposes_oci_worker_footprint_defaults() -> None:
    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    assert settings.temporal_critical_max_concurrent_activities == 16
    assert settings.temporal_default_max_concurrent_activities == 32
    assert settings.temporal_batch_max_concurrent_activities == 4
    assert settings.vee_max_decoded_table_bytes == 268_435_456


@pytest.mark.unit
def test_runtime_settings_parses_explicit_worker_footprint_overrides() -> None:
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_TEMPORAL_CRITICAL_MAX_CONCURRENT_ACTIVITIES": "8",
            "INTEGRENA_TEMPORAL_DEFAULT_MAX_CONCURRENT_ACTIVITIES": "24",
            "INTEGRENA_TEMPORAL_BATCH_MAX_CONCURRENT_ACTIVITIES": "2",
            "INTEGRENA_VEE_MAX_DECODED_TABLE_BYTES": "134217728",
        }
    )
    assert settings.temporal_critical_max_concurrent_activities == 8
    assert settings.temporal_default_max_concurrent_activities == 24
    assert settings.temporal_batch_max_concurrent_activities == 2
    assert settings.vee_max_decoded_table_bytes == 134_217_728


@pytest.mark.unit
@pytest.mark.parametrize(
    "env_key",
    [
        "INTEGRENA_TEMPORAL_CRITICAL_MAX_CONCURRENT_ACTIVITIES",
        "INTEGRENA_TEMPORAL_DEFAULT_MAX_CONCURRENT_ACTIVITIES",
        "INTEGRENA_TEMPORAL_BATCH_MAX_CONCURRENT_ACTIVITIES",
        "INTEGRENA_VEE_MAX_DECODED_TABLE_BYTES",
    ],
)
@pytest.mark.parametrize("bad_value", ["0", "-5", "abc", "12.5"])
def test_runtime_settings_rejects_non_positive_worker_footprint_ints(
    env_key: str,
    bad_value: str,
) -> None:
    with pytest.raises(ValueError, match=env_key):
        RuntimeSettings.from_env({"INTEGRENA_ENV": "local", env_key: bad_value})

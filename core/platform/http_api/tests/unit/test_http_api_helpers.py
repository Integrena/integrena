"""Unit tests for Layer-1 http_api workflow_correlation, audit_helpers, and get_runtime_settings."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fastapi import FastAPI, HTTPException, Request

from config import RuntimeSettings
from http_api import (
    extract_workflow_correlation_id,
    get_runtime_settings,
    require_aware_now,
    validate_operator_reason,
    validate_optional_run_id,
)


@pytest.mark.unit
def test_extract_workflow_correlation_id_parses_stream_prefix() -> None:
    assert extract_workflow_correlation_id("stream-outage_telemetry-batch-42") == "batch-42"


@pytest.mark.unit
def test_extract_workflow_correlation_id_parses_sync_prefix() -> None:
    assert extract_workflow_correlation_id("sync:ig_con_1:ig_cen_1:corr-99") == "corr-99"


@pytest.mark.unit
def test_extract_workflow_correlation_id_falls_back_to_trimmed_id() -> None:
    assert extract_workflow_correlation_id("  cmd:hook:abc  ") == "cmd:hook:abc"


@pytest.mark.unit
def test_validate_operator_reason_enforces_bounds() -> None:
    assert validate_operator_reason("   ").is_err
    assert validate_operator_reason("1234").is_err
    ok = validate_operator_reason("  INC-12345 operator retry  ")
    assert ok.is_ok
    assert ok.unwrap() == "INC-12345 operator retry"


@pytest.mark.unit
def test_validate_optional_run_id_enforces_safe_charset() -> None:
    assert validate_optional_run_id(None).unwrap() is None
    assert validate_optional_run_id("   ").unwrap() is None
    assert validate_optional_run_id("run_123-abc").unwrap() == "run_123-abc"
    assert validate_optional_run_id("../bad").is_err


@pytest.mark.unit
def test_require_aware_now_rejects_naive_datetime() -> None:
    assert require_aware_now(lambda: datetime(2026, 1, 1, 12, 0, 0)).is_err
    ok = require_aware_now(lambda: datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC))
    assert ok.is_ok


@pytest.mark.unit
def test_get_runtime_settings_returns_configured_settings_or_503() -> None:
    app = FastAPI()
    req = Request({"type": "http", "app": app, "headers": []})
    with pytest.raises(HTTPException) as exc:
        get_runtime_settings(req)
    assert exc.value.status_code == 503

    settings = RuntimeSettings.from_env({"INTEGRENA_ENV": "local"})
    app.state.settings = settings
    assert get_runtime_settings(req) is settings

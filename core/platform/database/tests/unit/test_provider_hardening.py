"""SRP unit tests for DatabaseProvider pool/timeout guardrails and inline JSONB size caps."""

from __future__ import annotations

import pytest

from database import (
    DEFAULT_DB_COMMAND_TIMEOUT_SECONDS,
    DEFAULT_DB_IDLE_IN_TX_TIMEOUT_MS,
    DEFAULT_DB_POOL_RECYCLE_SECONDS,
    DEFAULT_DB_POOL_TIMEOUT_SECONDS,
    DEFAULT_DB_STATEMENT_TIMEOUT_MS,
    MAX_INLINE_JSONB_BYTES,
    DatabaseConfigurationError,
    DatabaseProvider,
    validate_inline_jsonb_size,
)
from database.provider import _build_connect_args


@pytest.mark.unit
def test_build_connect_args_enforces_direct_pg_timeouts() -> None:
    direct_args = _build_connect_args(
        server_settings=None,
        statement_cache_size=None,
        command_timeout_seconds=DEFAULT_DB_COMMAND_TIMEOUT_SECONDS,
        statement_timeout_ms=None,
        idle_in_transaction_session_timeout_ms=None,
    )
    assert direct_args["command_timeout"] == DEFAULT_DB_COMMAND_TIMEOUT_SECONDS
    settings = direct_args["server_settings"]
    assert isinstance(settings, dict)
    assert settings["statement_timeout"] == str(DEFAULT_DB_STATEMENT_TIMEOUT_MS)
    assert settings["idle_in_transaction_session_timeout"] == str(DEFAULT_DB_IDLE_IN_TX_TIMEOUT_MS)


@pytest.mark.unit
def test_build_connect_args_preserves_pgbouncer_tx_mode_safety() -> None:
    pgbouncer_args = _build_connect_args(
        server_settings={"search_path": "public"},
        statement_cache_size=0,
        command_timeout_seconds=15.0,
        statement_timeout_ms=None,
        idle_in_transaction_session_timeout_ms=None,
    )
    assert pgbouncer_args["statement_cache_size"] == 0
    assert pgbouncer_args["command_timeout"] == 15.0
    pb_settings = pgbouncer_args["server_settings"]
    assert isinstance(pb_settings, dict)
    assert "statement_timeout" not in pb_settings
    assert "idle_in_transaction_session_timeout" not in pb_settings


@pytest.mark.unit
@pytest.mark.asyncio
async def test_database_provider_applies_pool_recycle_settings() -> None:
    provider = DatabaseProvider.from_url(
        "postgresql://integrena:local@localhost:5432/integrena",
        pool_size=8,
        max_overflow=12,
        pool_recycle=DEFAULT_DB_POOL_RECYCLE_SECONDS,
        pool_timeout=DEFAULT_DB_POOL_TIMEOUT_SECONDS,
        command_timeout_seconds=20.0,
    )
    assert provider.engine.pool._recycle == DEFAULT_DB_POOL_RECYCLE_SECONDS
    await provider.close()


@pytest.mark.unit
def test_database_provider_rejects_invalid_pool_timeout_options() -> None:

    with pytest.raises(DatabaseConfigurationError, match="pool_size"):
        DatabaseProvider.from_url(
            "postgresql://integrena:local@localhost:5432/integrena", pool_size=0
        )
    with pytest.raises(DatabaseConfigurationError, match="max_overflow"):
        DatabaseProvider.from_url(
            "postgresql://integrena:local@localhost:5432/integrena", max_overflow=-1
        )
    with pytest.raises(DatabaseConfigurationError, match="pool_recycle"):
        DatabaseProvider.from_url(
            "postgresql://integrena:local@localhost:5432/integrena", pool_recycle=-2
        )
    with pytest.raises(DatabaseConfigurationError, match="pool_timeout"):
        DatabaseProvider.from_url(
            "postgresql://integrena:local@localhost:5432/integrena", pool_timeout=0
        )
    with pytest.raises(DatabaseConfigurationError, match="command_timeout_seconds"):
        DatabaseProvider.from_url(
            "postgresql://integrena:local@localhost:5432/integrena", command_timeout_seconds=0
        )
    with pytest.raises(DatabaseConfigurationError, match="statement_timeout_ms"):
        DatabaseProvider.from_url(
            "postgresql://integrena:local@localhost:5432/integrena", statement_timeout_ms=-1
        )
    with pytest.raises(DatabaseConfigurationError, match="idle_in_transaction_session_timeout_ms"):
        DatabaseProvider.from_url(
            "postgresql://integrena:local@localhost:5432/integrena",
            idle_in_transaction_session_timeout_ms=-1,
        )


@pytest.mark.unit
def test_validate_inline_jsonb_size_enforces_64kib_claim_check_cap() -> None:
    assert validate_inline_jsonb_size(None, field_name="request_payload_json") == 0
    small_size = validate_inline_jsonb_size({"ok": True}, field_name="request_payload_json")
    assert small_size > 0

    oversized = {"blob": "x" * MAX_INLINE_JSONB_BYTES}
    with pytest.raises(ValueError, match="exceeds maximum size"):
        validate_inline_jsonb_size(oversized, field_name="request_payload_json")

    with pytest.raises(ValueError, match="max_bytes"):
        validate_inline_jsonb_size({"a": 1}, field_name="request_payload_json", max_bytes=0)

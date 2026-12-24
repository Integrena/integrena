"""Database infrastructure constants and production resilience defaults."""

from __future__ import annotations

from enum import StrEnum
from typing import Final

MAX_PG_IDENTIFIER_LENGTH: Final[int] = 63

DEFAULT_DB_POOL_SIZE: Final[int] = 10
DEFAULT_DB_MAX_OVERFLOW: Final[int] = 20
DEFAULT_DB_POOL_RECYCLE_SECONDS: Final[int] = 1800
DEFAULT_DB_POOL_TIMEOUT_SECONDS: Final[float] = 30.0
DEFAULT_DB_COMMAND_TIMEOUT_SECONDS: Final[float] = 30.0
DEFAULT_DB_STATEMENT_TIMEOUT_MS: Final[int] = 30_000
DEFAULT_DB_IDLE_IN_TX_TIMEOUT_MS: Final[int] = 60_000

# Hard cap on inline JSONB request/response payloads in operational ledgers to prevent TOAST bloat.
# Larger payloads must spill to Object Storage via Bronze / Claim-Check URIs.
MAX_INLINE_JSONB_BYTES: Final[int] = 65_536
INLINE_JSONB_PAYLOAD_TOO_LARGE_CODE: Final[str] = "INLINE_JSONB_PAYLOAD_TOO_LARGE"


class PartitionCadence(StrEnum):
    """Time-range granularity for PostgreSQL declarative partitioning."""

    DAILY = "daily"
    WEEKLY = "weekly"
    MONTHLY = "monthly"


class PartitionDetachStatus(StrEnum):
    """Outcome status for non-blocking PostgreSQL partition detach operations."""

    DETACHED = "detached"
    NOT_FOUND = "not_found"


__all__ = [
    "DEFAULT_DB_COMMAND_TIMEOUT_SECONDS",
    "DEFAULT_DB_IDLE_IN_TX_TIMEOUT_MS",
    "DEFAULT_DB_MAX_OVERFLOW",
    "DEFAULT_DB_POOL_RECYCLE_SECONDS",
    "DEFAULT_DB_POOL_SIZE",
    "DEFAULT_DB_POOL_TIMEOUT_SECONDS",
    "DEFAULT_DB_STATEMENT_TIMEOUT_MS",
    "INLINE_JSONB_PAYLOAD_TOO_LARGE_CODE",
    "MAX_INLINE_JSONB_BYTES",
    "MAX_PG_IDENTIFIER_LENGTH",
    "PartitionCadence",
    "PartitionDetachStatus",
]

"""Shared UTC clock and Temporal run_id validation helpers for Layer-1 HTTP API."""

from __future__ import annotations

import re

from audit import (
    MAX_OPERATOR_REASON_LENGTH,
    MIN_OPERATOR_REASON_LENGTH,
    validate_operator_reason,
)
from seedwork import (
    DomainError,
    Result,
    ValidationError,
    require_aware_now,
    utc_now,
)

_SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,128}$")


def validate_optional_run_id(raw_run_id: str | None) -> Result[str | None, DomainError]:
    """Validate an optional Temporal run_id before writing any NERC CIP audit log entry."""
    if raw_run_id is None:
        return Result.ok(None)
    cleaned = raw_run_id.strip()
    if not cleaned:
        return Result.ok(None)
    if not _SAFE_RUN_ID_RE.fullmatch(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_RUN_ID",
                message="run_id must be 1-128 alphanumeric, underscore, or hyphen characters.",
            )
        )
    return Result.ok(cleaned)


__all__ = [
    "MAX_OPERATOR_REASON_LENGTH",
    "MIN_OPERATOR_REASON_LENGTH",
    "require_aware_now",
    "utc_now",
    "validate_operator_reason",
    "validate_optional_run_id",
]

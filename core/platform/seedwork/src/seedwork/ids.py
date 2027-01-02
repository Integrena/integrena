"""Cryptographically secure prefix-based identifier generation."""

from __future__ import annotations

import re
import secrets
from typing import Final

TRACE_ID_PREFIX: Final[str] = "ig_trc"
_WHITESPACE_RE: Final[re.Pattern[str]] = re.compile(r"\s")


def generate_id(prefix: str, *, byte_length: int = 12) -> str:
    """Generate a prefixed cryptographically random URL-safe hex identifier."""
    raw_prefix = prefix.strip()
    if not raw_prefix or _WHITESPACE_RE.search(raw_prefix) is not None or raw_prefix.endswith("_"):
        raise ValueError(
            "ID prefix must be non-empty, contain no whitespace, and not end with '_'."
        )
    if isinstance(byte_length, bool) or byte_length <= 0:
        raise ValueError("byte_length must be a positive integer.")
    return f"{raw_prefix}_{secrets.token_hex(byte_length)}"

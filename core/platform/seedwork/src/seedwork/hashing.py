"""Deterministic canonical JSON serialization and SHA-256 request-fingerprint helpers."""

from __future__ import annotations

import hashlib
import json

from seedwork.types import JsonValue

_CANONICAL_JSON_ENCODER = json.JSONEncoder(
    separators=(",", ":"),
    sort_keys=True,
    ensure_ascii=False,
).encode
_COMPACT_JSON_ENCODER = json.JSONEncoder(
    separators=(",", ":"),
    ensure_ascii=False,
).encode


def canonical_json_bytes(payload: JsonValue) -> bytes:
    """Serialize any JSON value deterministically as sorted compact UTF-8 bytes."""
    return _CANONICAL_JSON_ENCODER(payload).encode("utf-8")


def compact_json_bytes(payload: JsonValue) -> bytes:
    """Serialize any JSON value as compact UTF-8 bytes preserving key insertion order."""
    return _COMPACT_JSON_ENCODER(payload).encode("utf-8")


def canonical_json_sha256(payload: JsonValue) -> str:
    """Return a 64-char lowercase hex SHA-256 fingerprint for a canonical JSON value."""
    return hashlib.sha256(canonical_json_bytes(payload)).hexdigest()


__all__ = ["canonical_json_bytes", "canonical_json_sha256", "compact_json_bytes"]

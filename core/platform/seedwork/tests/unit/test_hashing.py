"""Pure unit tests for seedwork.hashing canonical JSON SHA-256 helpers."""

from __future__ import annotations

from seedwork import (
    canonical_json_bytes,
    canonical_json_sha256,
    compact_json_bytes,
    is_valid_sha256,
)


def test_canonical_json_sha256_is_order_independent_for_object_keys() -> None:
    fp_a = canonical_json_sha256({"b": 2, "a": [1, {"z": True, "y": "ok"}]})
    fp_b = canonical_json_sha256({"a": [1, {"y": "ok", "z": True}], "b": 2})
    assert fp_a == fp_b
    assert is_valid_sha256(fp_a)


def test_canonical_json_sha256_distinguishes_value_changes() -> None:
    fp_a = canonical_json_sha256({"requestId": "R1", "items": ["A", "B"]})
    fp_b = canonical_json_sha256({"requestId": "R1", "items": ["B", "A"]})
    assert fp_a != fp_b


def test_canonical_json_bytes_emits_compact_sorted_utf8() -> None:
    raw = canonical_json_bytes({"z": 1, "a": "café"})
    assert raw == '{"a":"café","z":1}'.encode()


def test_compact_json_bytes_preserves_key_order_without_whitespace() -> None:
    raw = compact_json_bytes({"z": 1, "a": "café"})
    assert raw == '{"z":1,"a":"café"}'.encode()

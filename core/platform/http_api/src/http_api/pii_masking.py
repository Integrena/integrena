"""Industry-agnostic server-side PII masking and declarative entity row serialization."""

from __future__ import annotations

from collections.abc import Mapping

from runtime.entity_specs import (
    EntityTableSpec,
    PiiMaskStrategy,
    PiiVisibilityMode,
    to_json_scalar,
)
from seedwork import JsonDict


def mask_name(value: str) -> str:
    """Mask personal name preserving only the leading character of each word."""
    parts = [p for p in value.strip().split() if p]
    if not parts:
        return "***"
    return " ".join(f"{part[0]}***" for part in parts)


def mask_email(value: str | None) -> str | None:
    """Mask email local-part while preserving domain visibility for operators."""
    if value is None or "@" not in value:
        return None if value is None else "***"
    local, domain = value.split("@", 1)
    prefix = local[:2] if len(local) >= 2 else local[:1]
    return f"{prefix}***@{domain}"


def mask_phone(value: str | None) -> str | None:
    """Mask phone number preserving only the trailing 4 digits."""
    if value is None:
        return None
    digits = "".join(ch for ch in value if ch.isdigit())
    suffix = digits[-4:] if len(digits) >= 4 else "***"
    return f"***-***-{suffix}"


def mask_address(value: str | None) -> str | None:
    """Mask street number while retaining street name context."""
    if value is None:
        return None
    parts = value.strip().split()
    if len(parts) <= 1:
        return "***"
    return f"*** {' '.join(parts[1:])}"


def apply_pii_mask(value: object, strategy: PiiMaskStrategy) -> object:
    """Apply a declarative PII masking strategy to a single raw field value."""
    if strategy is PiiMaskStrategy.NONE or value is None:
        return value
    if strategy is PiiMaskStrategy.REDACT:
        return None
    as_text = str(value)
    if strategy is PiiMaskStrategy.NAME:
        return mask_name(as_text)
    if strategy is PiiMaskStrategy.EMAIL:
        return mask_email(as_text)
    if strategy is PiiMaskStrategy.PHONE:
        return mask_phone(as_text)
    if strategy is PiiMaskStrategy.ADDRESS:
        return mask_address(as_text)
    return None


def serialize_entity_row(
    raw_row: Mapping[str, object],
    spec: EntityTableSpec,
    *,
    visibility_mode: PiiVisibilityMode,
) -> JsonDict:
    """Serialize one raw table mapping into a deterministic masked/unmasked JSON row dict."""
    unmasked = visibility_mode is PiiVisibilityMode.UNMASKED
    mask_by_key: dict[str, PiiMaskStrategy] = {}
    ordered_keys: list[str] = []
    seen: set[str] = set()

    if spec.id_column and spec.id_column not in seen:
        ordered_keys.append(spec.id_column)
        seen.add(spec.id_column)
        mask_by_key[spec.id_column] = PiiMaskStrategy.NONE

    for col in spec.columns:
        if col.key not in seen:
            ordered_keys.append(col.key)
            seen.add(col.key)
        mask_by_key[col.key] = col.pii_mask

    for extra in spec.extra_serialized_fields:
        if extra.key not in seen:
            ordered_keys.append(extra.key)
            seen.add(extra.key)
        mask_by_key[extra.key] = extra.pii_mask

    result: JsonDict = {}
    for key in ordered_keys:
        raw_val = raw_row.get(key)
        effective_val = raw_val if unmasked else apply_pii_mask(raw_val, mask_by_key[key])
        result[key] = to_json_scalar(effective_val)
    return result


__all__ = [
    "apply_pii_mask",
    "mask_address",
    "mask_email",
    "mask_name",
    "mask_phone",
    "serialize_entity_row",
    "to_json_scalar",
]

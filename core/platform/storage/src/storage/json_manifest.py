"""Industry-agnostic Claim-Check JSON manifest read/write/sharding helpers over ObjectStoragePort."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence

from seedwork import (
    DomainError,
    JsonDict,
    JsonValue,
    NotFoundError,
    PayloadTooLargeError,
    Result,
    ValidationError,
)
from storage.ports import ObjectStoragePort


async def read_bounded_bytes(
    storage: ObjectStoragePort,
    *,
    uri: str,
    max_bytes: int,
    too_large_code: str = "OBJECT_PAYLOAD_TOO_LARGE",
    label: str = "Object payload",
) -> Result[bytes, DomainError]:
    """Read an object from Object Storage and enforce a hard in-memory byte budget."""
    clean_uri = uri.strip()
    blob_res = await storage.get_bytes(clean_uri)
    if blob_res.is_err:
        return Result.fail(blob_res.unwrap_err())
    payload_bytes = blob_res.unwrap()
    if len(payload_bytes) > max_bytes:
        return Result.fail(
            PayloadTooLargeError(
                code=too_large_code,
                message=(
                    f"{label} '{clean_uri}' ({len(payload_bytes)} bytes) exceeds "
                    f"configured memory budget ({max_bytes} bytes)."
                ),
                remediation_hint="Reduce artifact size or split into smaller chunks before processing.",
            )
        )
    return Result.ok(payload_bytes)


async def require_object_exists(
    storage: ObjectStoragePort,
    *,
    uri: str | None,
    missing_code: str = "ARTIFACT_MISSING",
    not_found_code: str = "ARTIFACT_NOT_FOUND",
    missing_message: str | None = None,
    remediation_hint: str | None = None,
) -> Result[str, DomainError]:
    """Validate a non-blank storage URI and verify that the backing object exists."""
    clean_uri = uri.strip() if isinstance(uri, str) else ""
    if not clean_uri:
        return Result.fail(
            ValidationError(
                code=missing_code,
                message=missing_message or "Object Storage URI is missing.",
                remediation_hint=remediation_hint or "Provide a valid Object Storage artifact URI.",
            )
        )
    exists_res = await storage.exists(clean_uri)
    if exists_res.is_err:
        return Result.fail(exists_res.unwrap_err())
    if not exists_res.unwrap():
        return Result.fail(
            NotFoundError(
                code=not_found_code,
                message=f"Object Storage artifact '{clean_uri}' does not exist.",
                remediation_hint=remediation_hint
                or "Verify the object URI was archived before referencing it.",
            )
        )
    return Result.ok(clean_uri)


async def put_json_manifest(
    storage: ObjectStoragePort,
    *,
    uri: str,
    payload: JsonValue | Mapping[str, object] | Sequence[object],
) -> Result[str, DomainError]:
    """Serialize a JSON manifest compactly as UTF-8 and write it to Object Storage."""
    encoded = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return await storage.put_bytes(uri.strip(), encoded, content_type="application/json")


async def get_json_manifest(
    storage: ObjectStoragePort,
    *,
    uri: str,
    error_code: str = "INVALID_JSON_MANIFEST",
) -> Result[object, DomainError]:
    """Read and parse a UTF-8 JSON manifest from Object Storage."""
    blob_res = await storage.get_bytes(uri.strip())
    if blob_res.is_err:
        return Result.fail(blob_res.unwrap_err())
    try:
        decoded: object = json.loads(blob_res.unwrap().decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return Result.fail(
            ValidationError(
                code=error_code,
                message=f"JSON manifest '{uri}' is not valid UTF-8 JSON: {exc}",
                remediation_hint="Re-generate the Claim-Check JSON manifest in Object Storage.",
            )
        )
    return Result.ok(decoded)


def parse_json_string_list_bytes(
    raw: bytes,
    *,
    error_code: str = "INVALID_JSON_STRING_LIST",
    label: str = "Manifest",
) -> Result[list[str], DomainError]:
    """Parse UTF-8 JSON bytes representing a list of non-blank strings."""
    try:
        decoded: object = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return Result.fail(
            ValidationError(
                code=error_code,
                message=f"{label} is not valid UTF-8 JSON: {exc}",
                remediation_hint="Provide a valid UTF-8 JSON array of strings.",
            )
        )
    if not isinstance(decoded, list) or not all(isinstance(x, str) for x in decoded):
        return Result.fail(
            ValidationError(
                code=error_code,
                message=f"{label} must be a JSON array of strings.",
                remediation_hint="Serialize items as a JSON array of string identifiers.",
            )
        )
    return Result.ok([x.strip() for x in decoded if x.strip()])


async def get_json_string_list(
    storage: ObjectStoragePort,
    *,
    uri: str,
    error_code: str = "INVALID_JSON_STRING_LIST",
    label: str = "Manifest",
) -> Result[list[str], DomainError]:
    """Fetch and validate a JSON string-array manifest from Object Storage."""
    blob_res = await storage.get_bytes(uri.strip())
    if blob_res.is_err:
        return Result.fail(blob_res.unwrap_err())
    return parse_json_string_list_bytes(blob_res.unwrap(), error_code=error_code, label=label)


async def get_json_object_shard(
    storage: ObjectStoragePort,
    *,
    uri: str,
    group_key: str,
    start_index: int,
    count: int,
    manifest_error_code: str = "INVALID_JSON_MANIFEST",
    range_error_code: str = "INVALID_SHARD_RANGE",
) -> Result[list[JsonDict], DomainError]:
    """Load one bounded slice of JSON object records from a grouped Claim-Check manifest."""
    if start_index < 0 or count < 0:
        return Result.fail(
            ValidationError(
                code=range_error_code,
                message=f"Invalid shard range start={start_index}, count={count}.",
                remediation_hint="Ensure start_index >= 0 and count >= 0.",
            )
        )
    parsed_res = await get_json_manifest(storage, uri=uri, error_code=manifest_error_code)
    if parsed_res.is_err:
        return Result.fail(parsed_res.unwrap_err())
    decoded = parsed_res.unwrap()
    if not isinstance(decoded, dict):
        return Result.fail(
            ValidationError(
                code=manifest_error_code,
                message="Manifest root must be a JSON object keyed by group.",
                remediation_hint="Store grouped shard arrays in a top-level JSON object.",
            )
        )
    normalized_key = group_key.strip().lower()
    raw_list = decoded.get(normalized_key)
    if not isinstance(raw_list, list):
        return Result.fail(
            ValidationError(
                code=manifest_error_code,
                message=f"Manifest missing array for group '{normalized_key}'.",
                remediation_hint="Verify group_key matches a key in the Claim-Check manifest.",
            )
        )
    if start_index + count > len(raw_list):
        return Result.fail(
            ValidationError(
                code=range_error_code,
                message=(
                    f"Shard range [{start_index}:{start_index + count}] exceeds manifest length "
                    f"{len(raw_list)} for group '{normalized_key}'."
                ),
                remediation_hint="Verify shard bounds against the persisted Claim-Check manifest.",
            )
        )
    selected = raw_list[start_index : start_index + count] if count > 0 else []
    items: list[JsonDict] = []
    for entry in selected:
        if not isinstance(entry, dict):
            return Result.fail(
                ValidationError(
                    code=manifest_error_code,
                    message="Manifest shard entry must be a JSON object.",
                    remediation_hint="Ensure every item in the grouped shard array is a JSON object.",
                )
            )
        items.append(entry)
    return Result.ok(items)


__all__ = [
    "get_json_manifest",
    "get_json_object_shard",
    "get_json_string_list",
    "parse_json_string_list_bytes",
    "put_json_manifest",
    "read_bounded_bytes",
    "require_object_exists",
]

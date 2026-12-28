"""Claim-Check meter serial manifest helpers for MDM extraction slice planning."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from datetime import UTC, datetime, timedelta

from energy.use_cases.bulk_ami_extract.contracts import (
    MdmExtractWorkflowInput,
    PlannedSliceDto,
    VendorShardRangeDto,
)
from storage import ObjectStoragePort
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error

SLICE_SHARD_SIZE = 500
_EXTRACT_MANIFEST_PREFIX = "audit/mdm_extract_manifests"


def parse_aware_iso_utc(raw: str, *, field_name: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        raise_temporal_non_retryable_error(
            code="INVALID_TIMESTAMP",
            message=f"{field_name} is not a valid ISO-8601 timestamp: '{raw}'.",
        )
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise_temporal_non_retryable_error(
            code="NAIVE_TIMESTAMP",
            message=f"{field_name} must be timezone-aware UTC.",
        )
    return parsed.astimezone(UTC)


def split_time_windows(
    start_utc: datetime, end_utc: datetime, *, window_hours: int
) -> list[tuple[datetime, datetime]]:
    step = timedelta(hours=max(1, window_hours))
    windows: list[tuple[datetime, datetime]] = []
    cursor = start_utc
    while cursor < end_utc:
        nxt = min(cursor + step, end_utc)
        windows.append((cursor, nxt))
        cursor = nxt
    return windows


def manifest_uri_for(job_id: str, hes_vendor: str, hes_endpoint_key: str) -> str:
    safe_ep = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in hes_endpoint_key)
    ep_hash = hashlib.sha256(hes_endpoint_key.encode("utf-8")).hexdigest()[:8]
    return f"{_EXTRACT_MANIFEST_PREFIX}/{job_id}/{hes_vendor}/{safe_ep}_{ep_hash}.json"


def unmapped_uri_for(job_id: str) -> str:
    return f"{_EXTRACT_MANIFEST_PREFIX}/{job_id}/unmapped_serials.json"


def slice_plan_manifest_uri_for(job_id: str) -> str:
    return f"{_EXTRACT_MANIFEST_PREFIX}/{job_id}/slice_plan_manifest.json"


async def persist_slice_plan_manifest(
    *,
    object_storage: ObjectStoragePort,
    job_id: str,
    vendor_slices_map: Mapping[str, Sequence[PlannedSliceDto]],
) -> str:
    """Write the full slice plan to Object Storage so Temporal payloads stay strictly <8 KB."""
    uri = slice_plan_manifest_uri_for(job_id)
    serialized = {
        vendor: [asdict(slc) for slc in slices]
        for vendor, slices in sorted(vendor_slices_map.items())
    }
    payload = json.dumps(serialized, separators=(",", ":")).encode("utf-8")
    put_res = await object_storage.put_bytes(uri, payload, content_type="application/json")
    if put_res.is_err:
        raise_temporal_for_domain_error(put_res.unwrap_err())
    return uri


async def load_slice_plan_shard(
    *,
    object_storage: ObjectStoragePort,
    manifest_uri: str,
    hes_vendor: str,
    start_index: int,
    slice_count: int,
) -> list[PlannedSliceDto]:
    """Load one bounded slice shard directly from the Claim-Check S3 slice manifest."""
    if start_index < 0 or slice_count < 0:
        raise_temporal_non_retryable_error(
            code="INVALID_SLICE_SHARD_RANGE",
            message=f"Invalid slice shard range start={start_index}, count={slice_count}.",
        )
    blob_res = await object_storage.get_bytes(manifest_uri.strip())
    if blob_res.is_err:
        raise_temporal_for_domain_error(blob_res.unwrap_err())
    try:
        decoded: object = json.loads(blob_res.unwrap().decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise_temporal_non_retryable_error(
            code="INVALID_SLICE_MANIFEST",
            message=f"Slice plan manifest is not valid UTF-8 JSON: {exc}",
        )
    if not isinstance(decoded, dict):
        raise_temporal_non_retryable_error(
            code="INVALID_SLICE_MANIFEST",
            message="Slice plan manifest root must be a JSON object keyed by hes_vendor.",
        )
    vendor_key = hes_vendor.strip().lower()
    raw_list = decoded.get(vendor_key)
    if not isinstance(raw_list, list):
        raise_temporal_non_retryable_error(
            code="INVALID_SLICE_MANIFEST",
            message=f"Slice plan manifest missing slice array for vendor '{vendor_key}'.",
        )
    if start_index + slice_count > len(raw_list):
        raise_temporal_non_retryable_error(
            code="INVALID_SLICE_SHARD_RANGE",
            message=(
                f"Shard range [{start_index}:{start_index + slice_count}] exceeds manifest length "
                f"{len(raw_list)} for vendor '{vendor_key}'."
            ),
        )
    selected = raw_list[start_index : start_index + slice_count] if slice_count > 0 else []
    result: list[PlannedSliceDto] = []
    for item in selected:
        if not isinstance(item, dict):
            raise_temporal_non_retryable_error(
                code="INVALID_SLICE_MANIFEST",
                message="Slice plan manifest entry must be a JSON object.",
            )
        try:
            result.append(
                PlannedSliceDto(
                    slice_id=str(item["slice_id"]),
                    job_id=str(item["job_id"]),
                    hes_vendor=str(item["hes_vendor"]),
                    hes_endpoint_key=str(item["hes_endpoint_key"]),
                    slice_start_iso=str(item["slice_start_iso"]),
                    slice_end_iso=str(item["slice_end_iso"]),
                    meter_serials_uri=str(item["meter_serials_uri"]),
                    meter_count=int(item["meter_count"]),
                )
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise_temporal_non_retryable_error(
                code="INVALID_SLICE_MANIFEST",
                message=f"Malformed PlannedSliceDto entry in slice manifest: {exc}",
            )
    return result


def parse_serial_list_bytes(raw: bytes) -> list[str]:
    try:
        decoded = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise_temporal_non_retryable_error(
            code="INVALID_METER_MANIFEST",
            message=f"Meter serial manifest is not valid UTF-8 JSON: {exc}",
        )
    if not isinstance(decoded, list) or not all(isinstance(x, str) for x in decoded):
        raise_temporal_non_retryable_error(
            code="INVALID_METER_MANIFEST",
            message="Meter serial manifest must be a JSON array of strings.",
        )
    return [x.strip() for x in decoded if x.strip()]


async def load_input_serials(
    cmd: MdmExtractWorkflowInput,
    object_storage: ObjectStoragePort,
) -> list[str]:
    if cmd.meter_serials_uri and cmd.meter_serials_uri.strip():
        blob_res = await object_storage.get_bytes(cmd.meter_serials_uri.strip())
        if blob_res.is_err:
            raise_temporal_for_domain_error(blob_res.unwrap_err())
        raw_serials = parse_serial_list_bytes(blob_res.unwrap())
    else:
        raw_serials = list(cmd.meter_serials)
    return sorted({s.strip() for s in raw_serials if s and s.strip()})


async def persist_endpoint_manifests(
    *,
    object_storage: ObjectStoragePort,
    job_id: str,
    grouped_serials: dict[tuple[str, str], list[str]],
    unmapped: list[str],
) -> tuple[dict[tuple[str, str], str], str | None]:
    endpoint_uris: dict[tuple[str, str], str] = {}
    for (hes_vendor, hes_endpoint_key), serials in sorted(grouped_serials.items()):
        uri = manifest_uri_for(job_id, hes_vendor, hes_endpoint_key)
        payload = json.dumps(sorted(serials), separators=(",", ":")).encode("utf-8")
        put_res = await object_storage.put_bytes(uri, payload, content_type="application/json")
        if put_res.is_err:
            raise_temporal_for_domain_error(put_res.unwrap_err())
        endpoint_uris[(hes_vendor, hes_endpoint_key)] = uri

    unmapped_uri: str | None = None
    if unmapped:
        unmapped_uri = unmapped_uri_for(job_id)
        unmapped_bytes = json.dumps(sorted(unmapped), separators=(",", ":")).encode("utf-8")
        put_unmapped = await object_storage.put_bytes(
            unmapped_uri, unmapped_bytes, content_type="application/json"
        )
        if put_unmapped.is_err:
            raise_temporal_for_domain_error(put_unmapped.unwrap_err())
    return (endpoint_uris, unmapped_uri)


def build_vendor_shards(
    vendor_slices_map: Mapping[str, Sequence[PlannedSliceDto]],
    *,
    shard_size: int = SLICE_SHARD_SIZE,
) -> list[VendorShardRangeDto]:
    """Split each vendor's planned slices into bounded Claim-Check shard pointers."""
    shards: list[VendorShardRangeDto] = []
    for vendor, slices in sorted(vendor_slices_map.items()):
        for start in range(0, len(slices), shard_size):
            shards.append(
                VendorShardRangeDto(
                    hes_vendor=vendor,
                    start_index=start,
                    slice_count=min(shard_size, len(slices) - start),
                )
            )
    return shards

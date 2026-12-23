"""Claim-Check meter serial manifest helpers for MDM extraction slice planning."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta

from energy.use_cases.bulk_ami_extract.contracts import MdmExtractWorkflowInput
from storage import ObjectStoragePort
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error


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
    return f"audit/mdm_extract_manifests/{job_id}/{hes_vendor}/{safe_ep}_{ep_hash}.json"


def unmapped_uri_for(job_id: str) -> str:
    return f"audit/mdm_extract_manifests/{job_id}/unmapped_serials.json"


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

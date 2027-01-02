"""Pure deterministic domain rules for Bulk AMI Extraction (zero DB, HTTP, or Temporal imports)."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from energy.domain.models import ExtractionJobStatus, ExtractionSlice

_EXTRACT_MANIFEST_PREFIX = "audit/mdm_extract_manifests"


class CorrelationTier(StrEnum):
    """3-Tier async Bronze drop correlation strategy (with explicit ambiguity/orphan outcomes)."""

    EXPLICIT_CORRELATION_ID = "EXPLICIT_CORRELATION_ID"
    OPEN_SLICE_WINDOW_MATCH = "OPEN_SLICE_WINDOW_MATCH"
    UNSOLICITED_SCHEDULED_DROP = "UNSOLICITED_SCHEDULED_DROP"
    AMBIGUOUS_SLICE_MATCH = "AMBIGUOUS_SLICE_MATCH"
    ORPHANED_CORRELATION = "ORPHANED_CORRELATION"


class PartialSlaPolicy(StrEnum):
    """Explicit policy for CONSOLIDATED mode when SLA timeout expires with partial slices ready."""

    DELIVER_PARTIAL = "DELIVER_PARTIAL"
    FAIL_ON_PARTIAL = "FAIL_ON_PARTIAL"


class ExtractResponseAction(StrEnum):
    """Deterministic delivery action computed by Step 2 after recording an inbound HES response."""

    DELIVER_SINGLE = "DELIVER_SINGLE"
    DELIVER_CONSOLIDATED = "DELIVER_CONSOLIDATED"
    WAIT_FOR_SIBLINGS = "WAIT_FOR_SIBLINGS"
    NOOP = "NOOP"


class ExtractErrorCode(StrEnum):
    """Canonical error codes recorded on failed Bulk AMI extraction slices."""

    HES_DISPATCH_FAILED = "HES_DISPATCH_FAILED"
    HES_DROP_FAILED = "HES_DROP_FAILED"
    MDM_DELIVERY_FAILED = "MDM_DELIVERY_FAILED"
    PARTIAL_SLA_POLICY_FAIL = "PARTIAL_SLA_POLICY_FAIL"
    SLA_TIMEOUT = "SLA_TIMEOUT"
    SLICE_FAILED = "SLICE_FAILED"


@dataclass(frozen=True)
class BatchCorrelationResolution:
    """Result of the 3-tier async Bronze drop correlation resolver."""

    tier: CorrelationTier
    slice_id: str | None = None
    job_id: str | None = None
    trace_id: str | None = None
    candidate_slice_ids: tuple[str, ...] = ()


def resolve_extraction_job_status(
    *,
    total_slices: int,
    completed_slices: int,
    failed_slices: int,
    timed_out_slices: int,
) -> ExtractionJobStatus:
    """Single source of truth computing terminal ExtractionJobStatus from slice counts."""
    if total_slices == 0 or (failed_slices == 0 and timed_out_slices == 0):
        return ExtractionJobStatus.COMPLETED
    if completed_slices > 0:
        return ExtractionJobStatus.PARTIAL_SLA
    return ExtractionJobStatus.FAILED


def encode_extract_link_secondary_key(job_id: str, partial_sla_policy: str) -> str:
    """Encode ``(job_id, partial_sla_policy)`` into ``WorkflowLink.secondary_key``."""
    return f"{job_id.strip()}|{partial_sla_policy.strip()}"


def decode_extract_link_secondary_key(secondary_key: str | None) -> tuple[str, str]:
    """Decode ``(job_id, partial_sla_policy)`` from ``WorkflowLink.secondary_key``."""
    raw = (secondary_key or "").strip()
    if "|" in raw:
        job_id, policy = raw.split("|", 1)
        return job_id.strip(), policy.strip()
    return raw, ""


def split_time_windows(
    start_utc: datetime, end_utc: datetime, *, window_hours: int
) -> list[tuple[datetime, datetime]]:
    """Split a half-open UTC interval into contiguous bounded windows."""
    step = timedelta(hours=max(1, window_hours))
    windows: list[tuple[datetime, datetime]] = []
    cursor = start_utc
    while cursor < end_utc:
        nxt = min(cursor + step, end_utc)
        windows.append((cursor, nxt))
        cursor = nxt
    return windows


def manifest_uri_for(job_id: str, hes_vendor: str, hes_endpoint_key: str) -> str:
    """Build deterministic Claim-Check Object Storage URI for a vendor/endpoint serial list."""
    safe_ep = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in hes_endpoint_key)
    ep_hash = hashlib.sha256(hes_endpoint_key.encode("utf-8")).hexdigest()[:8]
    return f"{_EXTRACT_MANIFEST_PREFIX}/{job_id}/{hes_vendor}/{safe_ep}_{ep_hash}.json"


def unmapped_uri_for(job_id: str) -> str:
    """Build deterministic Claim-Check Object Storage URI for unmapped meter serials."""
    return f"{_EXTRACT_MANIFEST_PREFIX}/{job_id}/unmapped_serials.json"


def slice_plan_manifest_uri_for(job_id: str) -> str:
    """Build deterministic Claim-Check Object Storage URI for the full slice plan manifest."""
    return f"{_EXTRACT_MANIFEST_PREFIX}/{job_id}/slice_plan_manifest.json"


def mdm_delivery_idempotency_key(
    requested_by_system: str,
    correlation_id: str,
    slice_id: str,
    batch_id: str,
) -> str:
    """Build a bounded <=256-char idempotency key for downstream MDM Silver batch delivery."""
    clean_system = requested_by_system.strip().lower()
    raw = f"mdm:extract:{clean_system}:{correlation_id}:{slice_id}:{batch_id}"
    if len(raw) <= 256:
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]
    return f"mdm:extract:{clean_system[:32]}:{slice_id[:64]}:{batch_id[:64]}:{digest}"


def slice_overlaps_window(
    slc: ExtractionSlice,
    *,
    start_norm: datetime,
    end_norm: datetime,
) -> bool:
    """Half-open overlap for non-zero intervals so contiguous [D0,D1]/[D1,D2] slices never collide."""
    slc_start = slc.slice_start_utc.astimezone(UTC)
    slc_end = slc.slice_end_utc.astimezone(UTC)
    if start_norm < end_norm and slc_start < slc_end:
        return slc_start < end_norm and slc_end > start_norm
    return slc_start <= end_norm and slc_end >= start_norm


def disambiguate_exact_boundary(
    candidates: list[ExtractionSlice],
    *,
    start_norm: datetime,
    end_norm: datetime,
) -> list[ExtractionSlice]:
    """Narrow overlapping slice candidates to a unique exact boundary match when available."""
    if len(candidates) <= 1:
        return candidates
    exact = [
        slc
        for slc in candidates
        if slc.slice_start_utc.astimezone(UTC) == start_norm
        and slc.slice_end_utc.astimezone(UTC) == end_norm
    ]
    return exact if len(exact) == 1 else candidates


__all__ = [
    "BatchCorrelationResolution",
    "CorrelationTier",
    "ExtractErrorCode",
    "ExtractResponseAction",
    "PartialSlaPolicy",
    "decode_extract_link_secondary_key",
    "disambiguate_exact_boundary",
    "encode_extract_link_secondary_key",
    "manifest_uri_for",
    "mdm_delivery_idempotency_key",
    "resolve_extraction_job_status",
    "slice_overlaps_window",
    "slice_plan_manifest_uri_for",
    "split_time_windows",
    "unmapped_uri_for",
]

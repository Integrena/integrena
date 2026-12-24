"""Stage 0/1 HES slice refetch replay and ExtractionSlice audit reconciliation."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from datetime import datetime

import structlog
from temporalio import activity

from connectors.runtime.outbound import HesConnectorRegistry, HesSliceDispatchSpec
from energy.domain.models import (
    EnergyCanonicalEntityCode,
    ExtractionJobRepositoryPort,
    ExtractionSliceStatus,
    MeterHesBindingRepositoryPort,
)
from energy.use_cases.replay.contracts import (
    ReplayKind,
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from replay import REPLAY_ID_PREFIX
from seedwork import ConflictError, JsonDict, NotFoundError, generate_id
from storage import ObjectStoragePort
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


def _manifest_uri_for(job_id: str, hes_vendor: str, hes_endpoint_key: str) -> str:
    safe_ep = "".join(ch if ch.isalnum() or ch in "._-" else "_" for ch in hes_endpoint_key)
    ep_hash = hashlib.sha256(hes_endpoint_key.encode("utf-8")).hexdigest()[:8]
    return f"audit/mdm_extract_manifests/{job_id}/{hes_vendor}/{safe_ep}_{ep_hash}.json"


def _extract_string_list(raw: object) -> tuple[str, ...]:
    if not isinstance(raw, list):
        return ()
    return tuple(item.strip() for item in raw if isinstance(item, str) and item.strip())


async def _resolve_slice_serials(
    *,
    object_storage: ObjectStoragePort,
    hes_binding_repo: MeterHesBindingRepositoryPort | None,
    job_id: str,
    hes_vendor: str,
    hes_endpoint_key: str,
    payload_override: JsonDict | None,
) -> tuple[str, ...]:
    if payload_override:
        override_serials = _extract_string_list(payload_override.get("meter_serials"))
        if override_serials:
            return override_serials

    manifest_uri = _manifest_uri_for(job_id, hes_vendor, hes_endpoint_key)
    exists_res = await object_storage.exists(manifest_uri)
    if exists_res.is_ok and exists_res.unwrap():
        blob_res = await object_storage.get_bytes(manifest_uri)
        if blob_res.is_ok:
            try:
                parsed: object = json.loads(blob_res.unwrap().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                parsed = None
            serials = _extract_string_list(parsed)
            if serials:
                return serials

    if hes_binding_repo is not None:
        bindings = await hes_binding_repo.list_by_hes(
            hes_vendor,
            hes_endpoint_key,
            limit=1000,
        )
        if not bindings:
            bindings = await hes_binding_repo.list_by_hes(hes_vendor, limit=1000)
        return tuple(binding.meter_serial for binding in bindings)
    return ()


async def execute_slice_replay(
    cmd: ReplayWorkflowInput,
    *,
    extraction_job_repo: ExtractionJobRepositoryPort,
    object_storage: ObjectStoragePort,
    hes_binding_repo: MeterHesBindingRepositoryPort | None,
    hes_registry: HesConnectorRegistry | None,
    clock: Callable[[], datetime],
) -> ReplayWorkflowOutcomeDto:
    """Re-dispatch one ExtractionSlice to its upstream HES vendor and update slice state."""
    now_utc = clock()
    if activity.in_activity():
        activity.heartbeat(f"slice_replay:load:{cmd.target_id}")

    slc = await extraction_job_repo.get_slice_by_id(cmd.target_id)
    if slc is None:
        raise_temporal_non_retryable_error(
            code="EXTRACTION_SLICE_NOT_FOUND",
            message=f"Extraction slice '{cmd.target_id}' was not found for Stage 0 replay.",
        )
    if hes_registry is None:
        raise_temporal_non_retryable_error(
            code="HES_REGISTRY_UNAVAILABLE",
            message="HesConnectorRegistry is not configured on ReplayActivities.",
        )
    conn_res = hes_registry.resolve(slc.hes_vendor)
    if conn_res.is_err:
        raise_temporal_for_domain_error(conn_res.unwrap_err())

    serials = await _resolve_slice_serials(
        object_storage=object_storage,
        hes_binding_repo=hes_binding_repo,
        job_id=slc.job_id,
        hes_vendor=slc.hes_vendor,
        hes_endpoint_key=slc.hes_endpoint_key,
        payload_override=cmd.payload_override,
    )
    if not serials:
        raise_temporal_non_retryable_error(
            code="NO_SLICE_METERS_RESOLVED",
            message=(
                f"Unable to resolve meter serials for slice '{slc.id}' "
                f"(hes_vendor={slc.hes_vendor}, endpoint={slc.hes_endpoint_key})."
            ),
        )

    if activity.in_activity():
        activity.heartbeat(f"slice_replay:dispatch:{slc.id}")

    replay_suffix = cmd.trace_id or generate_id(REPLAY_ID_PREFIX)
    spec = HesSliceDispatchSpec(
        slice_id=slc.id,
        job_id=slc.job_id,
        correlation_id=cmd.correlation_id,
        hes_vendor=slc.hes_vendor,
        hes_endpoint_key=slc.hes_endpoint_key,
        meter_serials=serials,
        range_start_utc=slc.slice_start_utc,
        range_end_utc=slc.slice_end_utc,
        callback_url=None,
        idempotency_key=f"replay:slice:{slc.id}:{replay_suffix}",
        entity_type=EnergyCanonicalEntityCode.EXTRACTION_SLICE.value,
        contains_pii=False,
    )
    dispatch_res = await conn_res.unwrap().dispatch_interval_extract(spec)
    if dispatch_res.is_err:
        raise_temporal_for_domain_error(dispatch_res.unwrap_err())
    ack = dispatch_res.unwrap()

    update_res = await extraction_job_repo.update_slice_status(
        slice_id=cmd.target_id,
        status=ExtractionSliceStatus.DISPATCHED,
        updated_at_utc=now_utc,
    )
    if update_res.is_err:
        err = update_res.unwrap_err()
        if not isinstance(err, (NotFoundError, ConflictError)):
            raise_temporal_for_domain_error(err)
        logger.info(
            "replay_slice_status_unchanged",
            target_id=cmd.target_id,
            reason_code=err.code,
        )

    return ReplayWorkflowOutcomeDto(
        replay_kind=ReplayKind.SLICE_REPLAY.value,
        target_id=cmd.target_id,
        status="COMPLETED",
        detail=(
            f"Dispatched HES refetch for slice '{slc.id}' ({slc.hes_vendor}, "
            f"{len(serials)} meters, ack={ack.external_request_id})"
        ),
        delivery_ledger_id=ack.delivery_ledger_id,
        external_ack_id=ack.external_request_id,
    )

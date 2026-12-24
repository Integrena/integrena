"""Idempotent Claim-Check Silver slice & consolidated MDM HTTP/Kafka delivery helpers."""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from datetime import datetime

import structlog
from temporalio import activity
from temporalio.exceptions import ApplicationError

from connectors.runtime.outbound import BatchDeliveryMetadata, MdmEgressRegistry
from energy.domain.models import (
    EnergyCanonicalEntityCode,
    ExtractionJobRepositoryPort,
    ExtractionSliceStatus,
)
from energy.use_cases.bulk_ami_extract.contracts import (
    ConsolidatedDeliverRequestDto,
    SliceDeliverRequestDto,
    SliceDeliverResultDto,
)
from storage import ObjectStoragePort
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


def mdm_delivery_idempotency_key(
    requested_by_system: str,
    correlation_id: str,
    slice_id: str,
    batch_id: str,
) -> str:
    clean_system = requested_by_system.strip().lower()
    raw = f"mdm:extract:{clean_system}:{correlation_id}:{slice_id}:{batch_id}"
    if len(raw) <= 256:
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:32]
    return f"mdm:extract:{clean_system[:32]}:{slice_id[:64]}:{batch_id[:64]}:{digest}"


async def deliver_silver_slice(
    req: SliceDeliverRequestDto,
    *,
    mdm_registry: MdmEgressRegistry,
    object_storage: ObjectStoragePort,
    extraction_job_repo: ExtractionJobRepositoryPort,
    max_decoded_table_bytes: int,
    clock: Callable[[], datetime],
) -> SliceDeliverResultDto:
    """Fetch normalized Silver bytes within RAM budget, emit heartbeats, and deliver to MDM."""
    mdm_res = mdm_registry.resolve(req.requested_by_system)
    if mdm_res.is_err:
        raise_temporal_for_domain_error(mdm_res.unwrap_err())

    if activity.in_activity():
        activity.heartbeat(f"fetch_silver:{req.slice_id}")

    payload_res = await object_storage.get_bytes(req.silver_uri)
    if payload_res.is_err:
        raise_temporal_for_domain_error(payload_res.unwrap_err())

    payload_bytes = payload_res.unwrap()
    if len(payload_bytes) > max_decoded_table_bytes:
        raise_temporal_non_retryable_error(
            code="SILVER_PAYLOAD_TOO_LARGE",
            message=(
                f"Silver payload '{req.silver_uri}' ({len(payload_bytes)} bytes) exceeds "
                f"configured memory budget ({max_decoded_table_bytes} bytes)."
            ),
        )

    if activity.in_activity():
        activity.heartbeat(f"deliver_mdm:{req.slice_id}")

    metadata = BatchDeliveryMetadata(
        batch_id=req.batch_id,
        hes_vendor=req.hes_vendor,
        record_count=req.record_count,
        payload_sha256=req.payload_sha256,
        correlation_id=req.correlation_id,
        silver_uri=req.silver_uri,
        entity_type=EnergyCanonicalEntityCode.BATCH.value,
        contains_pii=False,
    )
    deliver_res = await mdm_res.unwrap().deliver_silver_batch(
        payload_bytes=payload_bytes,
        idempotency_key=mdm_delivery_idempotency_key(
            req.requested_by_system, req.correlation_id, req.slice_id, req.batch_id
        ),
        metadata=metadata,
    )
    if deliver_res.is_err:
        raise_temporal_for_domain_error(deliver_res.unwrap_err())
    receipt = deliver_res.unwrap()

    update_res = await extraction_job_repo.update_slice_status(
        slice_id=req.slice_id,
        status=ExtractionSliceStatus.DELIVERED,
        batch_manifest_id=req.batch_id,
        updated_at_utc=clock(),
    )
    if update_res.is_err:
        raise_temporal_for_domain_error(update_res.unwrap_err())

    return SliceDeliverResultDto(
        slice_id=req.slice_id,
        batch_id=req.batch_id,
        delivery_ledger_id=receipt.delivery_ledger_id,
        external_ack_id=receipt.external_ack_id,
        delivered=True,
    )


async def deliver_consolidated_batches(
    req: ConsolidatedDeliverRequestDto,
    *,
    mdm_registry: MdmEgressRegistry,
    object_storage: ObjectStoragePort,
    extraction_job_repo: ExtractionJobRepositoryPort,
    max_decoded_table_bytes: int,
    clock: Callable[[], datetime],
) -> list[SliceDeliverResultDto]:
    """Deliver all ready multi-HES Silver batches with heartbeats and per-batch isolation."""
    mdm_check = mdm_registry.resolve(req.requested_by_system)
    if mdm_check.is_err:
        raise_temporal_for_domain_error(mdm_check.unwrap_err())

    results: list[SliceDeliverResultDto] = []
    total = len(req.batches)
    for idx, batch in enumerate(req.batches):
        if activity.in_activity():
            activity.heartbeat(f"consolidated:{idx}/{total}")
        try:
            res = await deliver_silver_slice(
                SliceDeliverRequestDto(
                    correlation_id=req.correlation_id,
                    requested_by_system=req.requested_by_system,
                    slice_id=batch.slice_id,
                    batch_id=batch.batch_id,
                    silver_uri=batch.silver_uri,
                    record_count=batch.record_count,
                    payload_sha256=batch.payload_sha256,
                    hes_vendor=batch.hes_vendor,
                ),
                mdm_registry=mdm_registry,
                object_storage=object_storage,
                extraction_job_repo=extraction_job_repo,
                max_decoded_table_bytes=max_decoded_table_bytes,
                clock=clock,
            )
            results.append(res)
        except ApplicationError as exc:
            if not exc.non_retryable:
                raise
            logger.error(
                "consolidated_mdm_batch_rejected",
                correlation_id=req.correlation_id,
                requested_by_system=req.requested_by_system,
                slice_id=batch.slice_id,
                batch_id=batch.batch_id,
                error_type=exc.type,
                error=str(exc),
            )
            results.append(
                SliceDeliverResultDto(
                    slice_id=batch.slice_id,
                    batch_id=batch.batch_id,
                    delivery_ledger_id="",
                    external_ack_id=None,
                    delivered=False,
                )
            )
    return results

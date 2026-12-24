"""Stage 2 Quarantine reprocessing replay with row-targeted edits, heartbeats, and RAM caps."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime

from temporalio import activity

from energy.domain.models import (
    BatchManifest,
    BatchManifestRepositoryPort,
    EnergyIdPrefix,
    MeterAssetRepositoryPort,
)
from energy.domain.vee.engine_rules import PolarsPreVeeEngine
from energy.domain.vee.pipeline import (
    ReprocessMode,
    ReprocessQuarantineCommand,
    ReprocessQuarantineCoordinator,
    SchemaErrorPolicy,
)
from energy.domain.vee.ports import BatchIngestContext
from energy.domain.vee.schemas.arrow_schemas import parquet_bytes_to_table, table_to_parquet_bytes
from energy.domain.vee.sinks import ParquetSilverSink
from energy.use_cases.replay.activities.quarantine_overrides import (
    DEFAULT_REPLAY_HES_VENDOR,
    RepositoryMeterAssetSnapshot,
    apply_quarantine_overrides,
    parse_vendor_slug,
)
from energy.use_cases.replay.contracts import (
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from seedwork import ReplayKind, generate_id
from storage import ObjectStoragePort, StorageLayer
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error


async def execute_quarantine_reprocess(
    cmd: ReplayWorkflowInput,
    *,
    object_storage: ObjectStoragePort,
    batch_manifest_repo: BatchManifestRepositoryPort | None,
    meter_asset_repo: MeterAssetRepositoryPort | None,
    pre_vee_engine: PolarsPreVeeEngine,
    silver_sink: ParquetSilverSink,
    max_decoded_table_bytes: int,
    clock: Callable[[], datetime],
) -> ReplayWorkflowOutcomeDto:
    """Apply optional targeted Quarantine edits and re-evaluate through ReprocessQuarantineCoordinator."""
    now_utc = clock()
    if activity.in_activity():
        activity.heartbeat(f"quarantine_load:{cmd.target_id}")

    original_batch: BatchManifest | None = None
    if batch_manifest_repo is not None:
        original_batch = await batch_manifest_repo.get_by_id(cmd.target_id)

    quarantine_uri = cmd.artifact_uri or (
        original_batch.quarantine_uri if original_batch is not None else None
    )
    if not quarantine_uri or not quarantine_uri.strip():
        raise_temporal_non_retryable_error(
            code="NO_QUARANTINE_ARTIFACT",
            message=f"No Quarantine Parquet URI found for target '{cmd.target_id}'.",
        )
    quarantine_uri = quarantine_uri.strip()

    exists_res = await object_storage.exists(quarantine_uri)
    if exists_res.is_err:
        raise_temporal_for_domain_error(exists_res.unwrap_err())
    if not exists_res.unwrap():
        raise_temporal_non_retryable_error(
            code="REPLAY_ARTIFACT_NOT_FOUND",
            message=f"Object Storage artifact '{quarantine_uri}' does not exist.",
        )

    effective_quarantine_uri = quarantine_uri
    schema_policy = SchemaErrorPolicy.PRESERVE_SCHEMA_ERRORS
    reprocess_batch_id = generate_id(EnergyIdPrefix.BATCH_MANIFEST)

    if cmd.payload_override:
        if activity.in_activity():
            activity.heartbeat(f"quarantine_override:{reprocess_batch_id}")
        raw_q_res = await object_storage.get_bytes(quarantine_uri)
        if raw_q_res.is_err:
            raise_temporal_for_domain_error(raw_q_res.unwrap_err())
        decoded_res = await asyncio.to_thread(
            parquet_bytes_to_table,
            raw_q_res.unwrap(),
            max_uncompressed_bytes=max_decoded_table_bytes,
        )
        if decoded_res.is_err:
            raise_temporal_for_domain_error(decoded_res.unwrap_err())
        override_res = await asyncio.to_thread(
            apply_quarantine_overrides,
            decoded_res.unwrap(),
            cmd.payload_override,
        )
        if override_res.is_err:
            raise_temporal_for_domain_error(override_res.unwrap_err())
        edited_table, was_edited = override_res.unwrap()
        if was_edited:
            schema_policy = SchemaErrorPolicy.RECHECK_SCHEMA_ERRORS
            edited_bytes = await asyncio.to_thread(table_to_parquet_bytes, edited_table)
            key_res = object_storage.build_partitioned_key(
                layer=StorageLayer.QUARANTINE,
                stream_name="replays",
                batch_id=f"{reprocess_batch_id}_edited",
                extension="parquet",
                partition_date_utc=now_utc,
            )
            if key_res.is_err:
                raise_temporal_for_domain_error(key_res.unwrap_err())
            put_res = await object_storage.put_bytes(
                key_res.unwrap(),
                edited_bytes,
                content_type="application/vnd.apache.parquet",
            )
            if put_res.is_err:
                raise_temporal_for_domain_error(put_res.unwrap_err())
            effective_quarantine_uri = put_res.unwrap()

    if activity.in_activity():
        activity.heartbeat(f"quarantine_commit:{reprocess_batch_id}")

    vendor_raw = (
        original_batch.hes_vendor if original_batch is not None else DEFAULT_REPLAY_HES_VENDOR
    )
    endpoint_key = original_batch.hes_endpoint_key if original_batch is not None else "replay-local"
    coordinator = ReprocessQuarantineCoordinator(
        storage=object_storage,
        pre_vee_engine=pre_vee_engine,
        silver_sink=silver_sink,
        manifest_repo=batch_manifest_repo,
        max_decoded_table_bytes=max_decoded_table_bytes,
    )
    reprocess_res = await coordinator.commit(
        ReprocessQuarantineCommand(
            quarantine_uri=effective_quarantine_uri,
            context=BatchIngestContext(
                batch_id=cmd.target_id,
                hes_vendor=parse_vendor_slug(vendor_raw),
                hes_endpoint_key=endpoint_key,
                source_filename=effective_quarantine_uri.rsplit("/", 1)[-1],
                correlation_id=cmd.correlation_id,
                partition_date_utc=now_utc,
                original_batch_id=cmd.target_id,
            ),
            meter_assets=RepositoryMeterAssetSnapshot(meter_asset_repo),
            mode=ReprocessMode.COMMIT,
            schema_error_policy=schema_policy,
            reprocess_batch_id=reprocess_batch_id,
        ),
        now_utc=now_utc,
    )
    if reprocess_res.is_err:
        raise_temporal_for_domain_error(reprocess_res.unwrap_err())
    result = reprocess_res.unwrap()
    output_uri = (
        result.silver_receipt.silver_uri
        if result.silver_receipt is not None and result.silver_receipt.silver_uri is not None
        else result.remaining_quarantine_uri
    )
    return ReplayWorkflowOutcomeDto(
        replay_kind=ReplayKind.QUARANTINE_REPROCESS.value,
        target_id=cmd.target_id,
        status="COMPLETED",
        detail=(
            f"Quarantine reprocess complete for '{cmd.target_id}': "
            f"{result.diff.would_promote_to_silver} promoted to Silver, "
            f"{result.diff.would_remain_quarantined} remaining quarantined"
        ),
        output_artifact_uri=output_uri,
        promoted_row_count=result.diff.would_promote_to_silver,
    )

"""Zero-Dual-Schema backfill writers: authentic Bronze FileDropPort + in-process Energy VEE bridge."""

from __future__ import annotations

import asyncio
import io
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Protocol

import pyarrow as pa

from energy.domain.models import MeterAssetVeeSnapshot, ProfileType
from energy.domain.vee.engine_rules.engine import PolarsPreVeeEngine
from energy.domain.vee.ports.storage import BatchIngestContext
from energy.mappers.parsers.factory import default_vendor_parser_registry
from gridtwin.domain.assets import MeterDynamicState
from gridtwin.domain.ports import FileDropPort
from seedwork import DomainError, Result, ValidationError

_BASE_EFFECTIVE_FROM_UTC = datetime(2020, 1, 1, 0, 0, tzinfo=UTC)
_DEFAULT_HES_VENDOR = "landis_gyr"


@dataclass(frozen=True)
class BackfillChunkMetrics:
    """Outcome emitted after writing or normalizing one streaming backfill CSV chunk."""

    bronze_uri: str | None
    valid_rows: int
    quarantined_rows: int


class BackfillChunkWriter(Protocol):
    """Outbound port consuming streamed authentic vendor Bronze CSV chunks."""

    async def write_chunk(
        self,
        *,
        utility_id: str,
        job_id: str,
        chunk_index: int,
        csv_bytes: bytes,
        meters: Sequence[MeterDynamicState],
        now_utc: datetime,
    ) -> Result[BackfillChunkMetrics, DomainError]: ...


class BronzeDropBackfillWriter:
    """Drops authentic Landis+Gyr CMEP CSV backfill batches via FileDropPort."""

    def __init__(self, file_drop: FileDropPort) -> None:
        self._file_drop = file_drop

    async def write_chunk(
        self,
        *,
        utility_id: str,
        job_id: str,
        chunk_index: int,
        csv_bytes: bytes,
        meters: Sequence[MeterDynamicState],
        now_utc: datetime,
    ) -> Result[BackfillChunkMetrics, DomainError]:
        del meters, now_utc
        rel_path = f"backfill/{utility_id}/{job_id}/cmep_chunk_{chunk_index:05d}.csv"
        drop_res = await self._file_drop.drop_file(
            relative_path=rel_path,
            payload_bytes=csv_bytes,
            content_type="text/csv",
        )
        if drop_res.is_err:
            return Result.fail(drop_res.unwrap_err())
        return Result.ok(
            BackfillChunkMetrics(
                bronze_uri=drop_res.unwrap().uri,
                valid_rows=0,
                quarantined_rows=0,
            )
        )


def _meters_to_vee_snapshots(
    meters: Sequence[MeterDynamicState],
) -> tuple[MeterAssetVeeSnapshot, ...]:
    return tuple(
        MeterAssetVeeSnapshot(
            meter_serial=m.meter_serial,
            effective_from_utc=_BASE_EFFECTIVE_FROM_UTC,
            effective_to_utc=None,
            iana_timezone=m.iana_timezone,
            multiplier=Decimal(str(m.ct_pt_multiplier)),
            register_digits=5,
            is_solar_bidirectional=m.is_solar_bidirectional,
            service_point_code=m.service_point_code,
        )
        for m in meters
    )


class InProcessEnergyNormalizerBridge:
    """Passes generated Bronze CSV chunks directly through solutions/energy's real parser & Pre-VEE."""

    def __init__(self) -> None:
        self._parser_registry = default_vendor_parser_registry()
        self._vee_engine = PolarsPreVeeEngine()

    def _normalize_sync(
        self,
        *,
        job_id: str,
        chunk_index: int,
        csv_bytes: bytes,
        bronze_uri: str,
        meters: Sequence[MeterDynamicState],
        now_utc: datetime,
    ) -> Result[BackfillChunkMetrics, DomainError]:
        parser_res = self._parser_registry.resolve(_DEFAULT_HES_VENDOR)
        if parser_res.is_err:
            return Result.fail(parser_res.unwrap_err())
        parser = parser_res.unwrap()
        batch_id = f"{job_id}-c{chunk_index:05d}"
        ctx = BatchIngestContext(
            batch_id=batch_id,
            hes_vendor=_DEFAULT_HES_VENDOR,
            hes_endpoint_key="gridtwin-backfill",
            source_filename=f"cmep_chunk_{chunk_index:05d}.csv",
            default_profile_type=ProfileType.INTERVAL_LOAD,
        )
        stream_res = parser.parse_stream(io.BytesIO(csv_bytes), ctx)
        if stream_res.is_err:
            return Result.fail(stream_res.unwrap_err())
        batches = list(stream_res.unwrap())
        if not batches:
            return Result.ok(
                BackfillChunkMetrics(
                    bronze_uri=bronze_uri,
                    valid_rows=0,
                    quarantined_rows=0,
                )
            )
        raw_table = pa.Table.from_batches(batches)
        vee_res = self._vee_engine.evaluate(
            raw_table,
            context=ctx,
            bronze_uri=bronze_uri,
            meter_assets=_meters_to_vee_snapshots(meters),
            now_utc=now_utc.astimezone(UTC),
        )
        if vee_res.is_err:
            return Result.fail(vee_res.unwrap_err())
        counts = vee_res.unwrap().counts
        return Result.ok(
            BackfillChunkMetrics(
                bronze_uri=bronze_uri,
                valid_rows=counts.valid_row_count,
                quarantined_rows=counts.quarantined_row_count,
            )
        )

    async def write_chunk(
        self,
        *,
        utility_id: str,
        job_id: str,
        chunk_index: int,
        csv_bytes: bytes,
        meters: Sequence[MeterDynamicState],
        now_utc: datetime,
    ) -> Result[BackfillChunkMetrics, DomainError]:
        if not csv_bytes:
            return Result.fail(
                ValidationError(
                    code="EMPTY_BACKFILL_CHUNK",
                    message="Generated backfill CSV chunk is empty.",
                    remediation_hint="Ensure utility fleet has at least 1 meter.",
                )
            )
        bronze_uri = (
            f"memory://gridtwin/backfill/{utility_id}/{job_id}/cmep_chunk_{chunk_index:05d}.csv"
        )
        return await asyncio.to_thread(
            self._normalize_sync,
            job_id=job_id,
            chunk_index=chunk_index,
            csv_bytes=csv_bytes,
            bronze_uri=bronze_uri,
            meters=meters,
            now_utc=now_utc,
        )


__all__ = [
    "BackfillChunkMetrics",
    "BackfillChunkWriter",
    "BronzeDropBackfillWriter",
    "InProcessEnergyNormalizerBridge",
]

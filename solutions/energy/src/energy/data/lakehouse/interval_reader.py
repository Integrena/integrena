"""Silver Parquet custom entity reader for Interval Readings (implements CustomEntityReaderPort)."""

from __future__ import annotations

from collections.abc import Mapping

import structlog

from connections import ConnectionRepositoryPort
from energy.domain.entity_specs_ops import INTERVAL_READINGS_SPEC, EnergyFilterParam
from energy.domain.models import BatchManifestRepositoryPort, EnergyConnectionCategory
from energy.domain.vee.ports import SilverQueryFilter, SilverReadingsQueryPort
from runtime.entity_specs import PiiVisibilityMode, to_json_scalar
from runtime.read_model_contracts import CustomEntityReaderPort
from seedwork import DomainError, JsonDict, OpsPage, Result

logger = structlog.get_logger(__name__)

MAX_SILVER_BATCH_SCAN = 500


class IntervalReadingEntityReader(CustomEntityReaderPort):
    """CustomEntityReaderPort backed by Silver Parquet files via SilverReadingsQueryPort."""

    def __init__(
        self,
        *,
        batch_manifest_repo: BatchManifestRepositoryPort,
        silver_query: SilverReadingsQueryPort | None,
        connection_repo: ConnectionRepositoryPort | None = None,
    ) -> None:
        self._batch_manifest_repo = batch_manifest_repo
        self._silver_query = silver_query
        self._connection_repo = connection_repo

    async def list_rows(
        self,
        *,
        query: str | None,
        connection_id: str | None,
        status: str | None,
        extra_filters: Mapping[str, str],
        limit: int,
        offset: int,
        visibility_mode: PiiVisibilityMode,
    ) -> Result[OpsPage[JsonDict], DomainError]:
        _ = (status, visibility_mode)
        if self._silver_query is None:
            return Result.ok(OpsPage(items=(), total_count=0))
        hes_vendor = extra_filters.get(EnergyFilterParam.HES_VENDOR.value)
        batch_id = extra_filters.get(EnergyFilterParam.BATCH_ID.value)
        obis_code = extra_filters.get(EnergyFilterParam.OBIS_CODE.value)
        requested_vendor = hes_vendor.strip().lower() if hes_vendor and hes_vendor.strip() else None
        clean_conn_id = connection_id.strip() if connection_id and connection_id.strip() else None
        if clean_conn_id is not None:
            if self._connection_repo is None:
                return Result.ok(OpsPage(items=(), total_count=0))
            conn = await self._connection_repo.get_by_id(clean_conn_id)
            if conn is None:
                return Result.ok(OpsPage(items=(), total_count=0))
            conn_vendor = conn.vendor.strip().lower()
            if (
                conn.category == EnergyConnectionCategory.HES
                and requested_vendor is not None
                and requested_vendor != conn_vendor
            ):
                return Result.ok(OpsPage(items=(), total_count=0))
        silver_batches = await self._batch_manifest_repo.list_silver_batches(
            hes_vendor=requested_vendor,
            batch_id=batch_id.strip() if batch_id and batch_id.strip() else None,
            source_connection_id=clean_conn_id,
            limit=MAX_SILVER_BATCH_SCAN,
            offset=0,
        )
        if silver_batches.total_count > MAX_SILVER_BATCH_SCAN:
            logger.warning(
                "silver_batch_scan_truncated",
                total_batches=silver_batches.total_count,
                scan_limit=MAX_SILVER_BATCH_SCAN,
                hes_vendor=requested_vendor,
                connection_id=clean_conn_id,
            )
        silver_uris = tuple(b.silver_uri for b in silver_batches.items if b.silver_uri)
        if not silver_uris:
            return Result.ok(OpsPage(items=(), total_count=0))
        silver_res = await self._silver_query.query_silver_page(
            silver_uris,
            SilverQueryFilter(
                meter_serial=query.strip() if query and query.strip() else None,
                obis_code=obis_code.strip() if obis_code and obis_code.strip() else None,
                source_batch_id=batch_id.strip() if batch_id and batch_id.strip() else None,
                limit=limit,
                offset=offset,
            ),
        )
        if silver_res.is_err:
            return Result.fail(silver_res.unwrap_err())
        silver_page = silver_res.unwrap()
        raw_rows = silver_page.table.to_pylist()
        serialized_rows: list[JsonDict] = []
        for idx, raw_row in enumerate(raw_rows):
            row_dict: JsonDict = {
                col.key: to_json_scalar(raw_row.get(col.key))
                for col in INTERVAL_READINGS_SPEC.columns
            }
            row_discriminator = (
                raw_row.get("raw_byte_offset")
                if raw_row.get("raw_byte_offset") is not None
                else to_json_scalar(raw_row.get("measured_at_utc"))
            )
            row_dict["id"] = (
                f"{raw_row.get('source_batch_id', 'bat')}:"
                f"{raw_row.get('meter_serial', 'mtr')}:"
                f"{row_discriminator}:{raw_row.get('obis_code', idx)}"
            )
            serialized_rows.append(row_dict)
        return Result.ok(OpsPage(items=tuple(serialized_rows), total_count=silver_page.total_count))


__all__ = ["MAX_SILVER_BATCH_SCAN", "IntervalReadingEntityReader"]

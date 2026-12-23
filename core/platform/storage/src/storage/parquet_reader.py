"""Generic Parquet-bomb-safe bounded PyArrow readers (zero industry concepts)."""

from __future__ import annotations

import io
from collections.abc import Iterator, Sequence
from dataclasses import dataclass

import pyarrow as pa
import pyarrow.parquet as pq

DEFAULT_MAX_UNCOMPRESSED_PARQUET_BYTES = 256 * 1024 * 1024  # 256 MiB Parquet-bomb ceiling
DEFAULT_PARQUET_BATCH_ROWS = 8_192


class ParquetBombError(Exception):
    """Raised when a Parquet payload exceeds configured uncompressed or materialized ceilings."""


@dataclass(frozen=True)
class ParquetFileInfo:
    """Validated Parquet metadata returned before streaming record batches."""

    total_rows: int | None
    schema_names: frozenset[str]


def _check_uncompressed_metadata(
    pf: pq.ParquetFile,
    *,
    max_uncompressed_bytes: int,
) -> int | None:
    metadata = pf.metadata
    if metadata is None:
        return None
    total_uncompressed = sum(
        metadata.row_group(rg_idx).total_byte_size for rg_idx in range(metadata.num_row_groups)
    )
    if total_uncompressed > max_uncompressed_bytes:
        raise ParquetBombError(
            f"Parquet uncompressed size ({total_uncompressed} bytes) exceeds "
            f"safety limit ({max_uncompressed_bytes} bytes)."
        )
    return int(metadata.num_rows)


def read_parquet_table_bounded(
    parquet_bytes: bytes,
    *,
    columns: Sequence[str] | None = None,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_PARQUET_BYTES,
) -> pa.Table:
    """Decode an in-memory Parquet payload into a ``pa.Table`` enforcing memory ceilings."""
    if max_uncompressed_bytes < 1:
        raise ValueError("max_uncompressed_bytes must be >= 1.")
    pf = pq.ParquetFile(io.BytesIO(parquet_bytes))
    _check_uncompressed_metadata(pf, max_uncompressed_bytes=max_uncompressed_bytes)
    projected: list[str] | None = None
    if columns is not None:
        schema_names = set(pf.schema_arrow.names)
        projected = [col for col in columns if col in schema_names] or None
    table = pf.read(columns=projected)
    if int(table.nbytes) > max_uncompressed_bytes:
        raise ParquetBombError(
            f"Parquet materialized size ({table.nbytes} bytes) exceeds "
            f"safety limit ({max_uncompressed_bytes} bytes)."
        )
    return table


def inspect_parquet_file(
    parquet_bytes: bytes,
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_PARQUET_BYTES,
) -> tuple[pq.ParquetFile, ParquetFileInfo]:
    """Open and validate Parquet metadata against the uncompressed Parquet-bomb ceiling."""
    if max_uncompressed_bytes < 1:
        raise ValueError("max_uncompressed_bytes must be >= 1.")
    pf = pq.ParquetFile(io.BytesIO(parquet_bytes))
    total_rows = _check_uncompressed_metadata(pf, max_uncompressed_bytes=max_uncompressed_bytes)
    info = ParquetFileInfo(
        total_rows=total_rows,
        schema_names=frozenset(pf.schema_arrow.names),
    )
    return pf, info


def iter_parquet_batches_bounded(
    pf: pq.ParquetFile,
    *,
    columns: Sequence[str] | None = None,
    batch_size: int = DEFAULT_PARQUET_BATCH_ROWS,
    max_uncompressed_bytes: int = DEFAULT_MAX_UNCOMPRESSED_PARQUET_BYTES,
) -> Iterator[pa.RecordBatch]:
    """Stream ``pa.RecordBatch`` chunks from ``pf`` while enforcing a cumulative byte ceiling."""
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1.")
    if max_uncompressed_bytes < 1:
        raise ValueError("max_uncompressed_bytes must be >= 1.")
    materialized_bytes = 0
    for record_batch in pf.iter_batches(
        batch_size=batch_size, columns=list(columns) if columns else None
    ):
        materialized_bytes += int(record_batch.nbytes)
        if materialized_bytes > max_uncompressed_bytes:
            raise ParquetBombError(
                f"Parquet materialized size ({materialized_bytes} bytes) exceeds "
                f"safety limit ({max_uncompressed_bytes} bytes)."
            )
        yield record_batch


__all__ = [
    "DEFAULT_MAX_UNCOMPRESSED_PARQUET_BYTES",
    "DEFAULT_PARQUET_BATCH_ROWS",
    "ParquetBombError",
    "ParquetFileInfo",
    "inspect_parquet_file",
    "iter_parquet_batches_bounded",
    "read_parquet_table_bounded",
]

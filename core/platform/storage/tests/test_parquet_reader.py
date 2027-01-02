"""Pure unit tests for storage.parquet_reader bomb-safe bounded readers."""

from __future__ import annotations

import io

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from storage.parquet_reader import (
    ParquetBombError,
    inspect_parquet_file,
    iter_parquet_batches_bounded,
    read_parquet_table_bounded,
)


def _sample_parquet_bytes(rows: int = 10) -> bytes:
    table = pa.table(
        {
            "id": [f"row-{i}" for i in range(rows)],
            "value": [float(i) for i in range(rows)],
        }
    )
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


@pytest.mark.unit
def test_read_parquet_table_bounded_projects_columns() -> None:
    raw = _sample_parquet_bytes(5)
    table = read_parquet_table_bounded(raw, columns=("id", "missing_col"))
    assert table.column_names == ["id"]
    assert table.num_rows == 5


@pytest.mark.unit
def test_read_parquet_table_bounded_rejects_oversized_payload() -> None:
    raw = _sample_parquet_bytes(25)
    with pytest.raises(ParquetBombError):
        read_parquet_table_bounded(raw, max_uncompressed_bytes=16)


@pytest.mark.unit
def test_iter_parquet_batches_bounded_streams_all_rows() -> None:
    raw = _sample_parquet_bytes(7)
    pf, info = inspect_parquet_file(raw)
    assert info.total_rows == 7
    assert info.schema_names == frozenset({"id", "value"})

    batches = list(iter_parquet_batches_bounded(pf, columns=("id",), batch_size=3))
    assert sum(b.num_rows for b in batches) == 7


@pytest.mark.unit
def test_iter_parquet_batches_bounded_enforces_materialized_ceiling() -> None:
    raw = _sample_parquet_bytes(20)
    pf, _ = inspect_parquet_file(raw, max_uncompressed_bytes=1_000_000)
    with pytest.raises(ParquetBombError):
        list(iter_parquet_batches_bounded(pf, batch_size=5, max_uncompressed_bytes=8))


@pytest.mark.unit
def test_invalid_bounds_raise_value_error() -> None:
    raw = _sample_parquet_bytes(2)
    with pytest.raises(ValueError, match="max_uncompressed_bytes"):
        read_parquet_table_bounded(raw, max_uncompressed_bytes=0)
    pf, _ = inspect_parquet_file(raw)
    with pytest.raises(ValueError, match="batch_size"):
        list(iter_parquet_batches_bounded(pf, batch_size=0))

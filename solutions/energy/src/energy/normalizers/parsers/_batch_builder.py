"""Arrow RecordBatch chunking and unified bounded-RAM vendor stream dispatcher."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from typing import BinaryIO

import pyarrow as pa

from energy.logic.vee.ports.storage import BatchIngestContext
from energy.logic.vee.schemas.arrow_schemas import RAW_PARSED_SCHEMA
from energy.normalizers.parsers._csv_stream import iter_csv_stream_spans
from energy.normalizers.parsers._json_stream import iter_json_stream_spans
from energy.normalizers.parsers._row_coercion import (
    RawParsedRow,
    make_malformed_row,
    peek_stream_prefix,
    validate_parse_stream_inputs,
)
from energy.normalizers.parsers._xml_stream import iter_xml_stream_records
from seedwork import DomainError, Result

VendorRowMapper = Callable[
    [Mapping[str, object], BatchIngestContext, int, int],
    Iterator[RawParsedRow],
]


def rows_to_record_batch(
    rows: list[RawParsedRow],
    *,
    start_row_index: int = 0,
) -> pa.RecordBatch:
    """Convert a bounded list of RawParsedRow objects into a RAW_PARSED_SCHEMA RecordBatch."""
    count = len(rows)
    return pa.RecordBatch.from_arrays(
        [
            pa.array(range(start_row_index, start_row_index + count), type=pa.int64()),
            pa.array([r.meter_serial for r in rows], type=pa.string()),
            pa.array([r.service_point_code for r in rows], type=pa.string()),
            pa.array([r.profile_type for r in rows], type=pa.string()),
            pa.array([r.obis_code for r in rows], type=pa.string()),
            pa.array([r.raw_captured_at for r in rows], type=pa.string()),
            pa.array([r.raw_measured_at for r in rows], type=pa.string()),
            pa.array([r.interval_minutes for r in rows], type=pa.int32()),
            pa.array([r.raw_value for r in rows], type=pa.string()),
            pa.array([r.unit for r in rows], type=pa.string()),
            pa.array([r.revision for r in rows], type=pa.int32()),
            pa.array([r.status_word for r in rows], type=pa.int64()),
            pa.array([r.reading_reason for r in rows], type=pa.int32()),
            pa.array([r.data_source for r in rows], type=pa.int32()),
            pa.array([r.voltage_v for r in rows], type=pa.float64()),
            pa.array([r.vendor_quality_flag for r in rows], type=pa.string()),
            pa.array([r.raw_byte_offset for r in rows], type=pa.int64()),
            pa.array([r.raw_byte_length for r in rows], type=pa.int32()),
            pa.array([r.parse_error_code for r in rows], type=pa.string()),
            pa.array([r.parse_error_detail for r in rows], type=pa.string()),
        ],
        schema=RAW_PARSED_SCHEMA,
    )


def chunk_rows(
    rows: Iterator[RawParsedRow],
    *,
    chunk_size: int,
) -> Iterator[pa.RecordBatch]:
    """Yield bounded-RAM PyArrow RecordBatch chunks assigning sequential row_index centrally."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    buffer: list[RawParsedRow] = []
    next_index = 0
    for row in rows:
        buffer.append(row)
        if len(buffer) >= chunk_size:
            yield rows_to_record_batch(buffer, start_row_index=next_index)
            next_index += len(buffer)
            buffer.clear()
    if buffer:
        yield rows_to_record_batch(buffer, start_row_index=next_index)


def dispatch_vendor_stream(
    stream: BinaryIO,
    context: BatchIngestContext,
    *,
    chunk_size: int,
    vendor_label: str,
    xml_reading_tags: frozenset[str],
    xml_ancestor_keys: frozenset[str],
    row_mapper: VendorRowMapper,
) -> Result[Iterator[pa.RecordBatch], DomainError]:
    """Unified bounded-RAM XML/JSON/NDJSON/CSV dispatcher shared across HES vendor parsers."""
    input_err = validate_parse_stream_inputs(stream, chunk_size=chunk_size)
    if input_err is not None:
        return Result.fail(input_err)

    prefix = peek_stream_prefix(stream, 2048).lstrip(b"\xef\xbb\xbf \t\r\n")
    if not prefix:
        return Result.ok(iter(()))

    if prefix.startswith(b"<"):
        xml_res = iter_xml_stream_records(
            stream,
            reading_tags=xml_reading_tags,
            ancestor_context_keys=xml_ancestor_keys,
            vendor_label=vendor_label,
        )
        if xml_res.is_err:
            return Result.fail(xml_res.unwrap_err())

        def _iter_xml() -> Iterator[RawParsedRow]:
            for rec in xml_res.unwrap():
                if rec.error is not None:
                    yield make_malformed_row(
                        context=context,
                        byte_offset=rec.byte_offset,
                        byte_length=rec.byte_length,
                        detail=rec.error,
                    )
                    continue
                merged: dict[str, object] = {**rec.parent_fields, **rec.fields}
                yield from row_mapper(merged, context, rec.byte_offset, rec.byte_length)

        return Result.ok(chunk_rows(_iter_xml(), chunk_size=chunk_size))

    if prefix.startswith((b"[", b"{")):
        json_res = iter_json_stream_spans(stream)
        if json_res.is_err:
            return Result.fail(json_res.unwrap_err())

        def _iter_json() -> Iterator[RawParsedRow]:
            for span in json_res.unwrap():
                if span.decode_error is not None or not isinstance(span.value, Mapping):
                    yield make_malformed_row(
                        context=context,
                        byte_offset=span.byte_offset,
                        byte_length=span.byte_length,
                        detail=span.decode_error or f"{vendor_label} JSON row is not an object.",
                    )
                    continue
                lowered: dict[str, object] = {str(k).lower(): v for k, v in span.value.items()}
                yield from row_mapper(lowered, context, span.byte_offset, span.byte_length)

        return Result.ok(chunk_rows(_iter_json(), chunk_size=chunk_size))

    csv_res = iter_csv_stream_spans(stream)
    if csv_res.is_err:
        return Result.fail(csv_res.unwrap_err())

    def _iter_csv() -> Iterator[RawParsedRow]:
        for span in csv_res.unwrap():
            if span.error is not None or span.mapping is None:
                yield make_malformed_row(
                    context=context,
                    byte_offset=span.byte_offset,
                    byte_length=span.byte_length,
                    detail=span.error or f"Malformed {vendor_label} CSV row.",
                )
                continue
            yield from row_mapper(span.mapping, context, span.byte_offset, span.byte_length)

    return Result.ok(chunk_rows(_iter_csv(), chunk_size=chunk_size))

"""Streaming RFC-4180 CSV reader over BinaryIO with BOM stripping and DoS-bounded quotes."""

from __future__ import annotations

import csv
import io
from collections.abc import Iterator
from dataclasses import dataclass
from typing import BinaryIO

from energy.normalizers.parsers._row_coercion import UTF8_BOM
from seedwork import DomainError, Result, ValidationError

_MAX_CSV_RECORD_BYTES = 1024 * 1024
_MAX_CSV_CONTINUATION_LINES = 64


@dataclass(frozen=True, slots=True)
class CsvRowSpan:
    """Parsed lowercase-keyed CSV row paired with exact Bronze byte offset and length."""

    mapping: dict[str, object] | None
    byte_offset: int
    byte_length: int
    error: str | None = None


def _has_unclosed_rfc4180_quote(data: bytes | bytearray) -> bool:
    """Determine whether ``data`` ends inside an open RFC-4180 quoted field."""
    in_quotes = False
    at_field_start = True
    i = 0
    n = len(data)
    while i < n:
        b = data[i]
        if in_quotes:
            if b == 0x22:  # '"'
                if i + 1 < n and data[i + 1] == 0x22:
                    i += 2  # escaped ""
                    continue
                in_quotes = False
                at_field_start = False
        elif b == 0x22 and at_field_start:
            in_quotes = True
            at_field_start = False
        elif b in (0x2C, 0x0A, 0x0D):  # ',' or line break
            at_field_start = True
        else:
            at_field_start = False
        i += 1
    return in_quotes


def iter_csv_stream_spans(stream: BinaryIO) -> Result[Iterator[CsvRowSpan], DomainError]:
    """Stream RFC-4180 CSV rows in O(1) RAM with BOM stripping and bounded multiline quotes."""
    if not stream.seekable():
        return Result.fail(
            ValidationError(
                code="NON_SEEKABLE_STREAM",
                message="CSV streaming parser requires a seekable BinaryIO stream.",
                remediation_hint="Spool incoming streams into a seekable file handle before parsing.",
            )
        )
    stream.seek(0)
    header_raw = b""
    is_first_line = True
    while True:
        line = stream.readline()
        if not line:
            return Result.ok(iter(()))
        if is_first_line and line.startswith(UTF8_BOM):
            line = line[len(UTF8_BOM) :]
        is_first_line = False
        if line.strip():
            header_raw = line
            break
    try:
        header_text = header_raw.decode("utf-8")
        headers = [h.strip().lower() for h in next(csv.reader(io.StringIO(header_text)))]
    except (UnicodeDecodeError, csv.Error, StopIteration) as exc:
        return Result.fail(
            ValidationError(
                code="MALFORMED_CSV_HEADER",
                message=f"Failed to parse CSV header row: {exc}",
                remediation_hint="Verify Bronze CSV encoding (UTF-8) and header syntax.",
            )
        )

    def _iter() -> Iterator[CsvRowSpan]:
        while True:
            rec_offset = stream.tell()
            first_line = stream.readline()
            if not first_line:
                break
            if not first_line.strip():
                continue
            first_line_end = stream.tell()
            buf = bytearray(first_line)
            continuation_lines = 0
            overflowed = False
            while _has_unclosed_rfc4180_quote(buf):
                if (
                    continuation_lines >= _MAX_CSV_CONTINUATION_LINES
                    or len(buf) >= _MAX_CSV_RECORD_BYTES
                ):
                    overflowed = True
                    break
                cont = stream.readline()
                if not cont:
                    overflowed = True
                    break
                buf.extend(cont)
                continuation_lines += 1

            if overflowed:
                stream.seek(first_line_end)
                yield CsvRowSpan(
                    mapping=None,
                    byte_offset=rec_offset,
                    byte_length=len(first_line),
                    error="Unclosed CSV quote or oversized multiline record.",
                )
                continue

            try:
                decoded = bytes(buf).decode("utf-8")
                values = next(csv.reader(io.StringIO(decoded)))
                mapping: dict[str, object] = {
                    headers[i]: values[i] if i < len(values) else "" for i in range(len(headers))
                }
                yield CsvRowSpan(
                    mapping=mapping,
                    byte_offset=rec_offset,
                    byte_length=len(buf),
                )
            except (UnicodeDecodeError, csv.Error, StopIteration) as exc:
                yield CsvRowSpan(
                    mapping=None,
                    byte_offset=rec_offset,
                    byte_length=len(buf),
                    error=f"Malformed CSV record: {exc}",
                )

    return Result.ok(_iter())

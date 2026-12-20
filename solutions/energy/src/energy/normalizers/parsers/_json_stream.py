"""Bounded-RAM JSON, wrapped-object, and NDJSON BinaryIO stream entrypoints."""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import BinaryIO

from energy.normalizers.parsers._json_scanner import iter_streaming_json_array
from energy.normalizers.parsers._json_window import (
    JsonByteSpan,
    StreamingByteWindow,
    scan_json_string_end,
    scan_json_value_end,
    scan_window_string_end,
    scan_window_value_end,
    skip_ws_bytes,
)
from energy.normalizers.parsers._row_coercion import UTF8_BOM, peek_stream_prefix
from seedwork import DomainError, Result, ValidationError


def find_direct_object_field_bytes(
    obj_bytes: bytes,
    target_key: str,
) -> tuple[int, int] | None:
    """Locate the (value_start, value_end) byte span of a DIRECT top-level key in a JSON object.

    Walks keys structurally at depth 1 — never matches keys inside nested objects or string values!
    """
    end = len(obj_bytes)
    pos = skip_ws_bytes(obj_bytes, 0, end)
    if pos >= end or obj_bytes[pos] != 0x7B:  # '{'
        return None
    pos = skip_ws_bytes(obj_bytes, pos + 1, end)
    if pos < end and obj_bytes[pos] == 0x7D:  # '}'
        return None

    try:
        while pos < end:
            key_start = skip_ws_bytes(obj_bytes, pos, end)
            if key_start >= end or obj_bytes[key_start] != 0x22:
                return None
            key_end = scan_json_string_end(obj_bytes, key_start, end)
            key_str = str(json.loads(obj_bytes[key_start:key_end].decode("utf-8")))
            colon_pos = skip_ws_bytes(obj_bytes, key_end, end)
            if colon_pos >= end or obj_bytes[colon_pos] != 0x3A:  # ':'
                return None
            val_start = skip_ws_bytes(obj_bytes, colon_pos + 1, end)
            val_end = scan_json_value_end(obj_bytes, val_start, end)
            if key_str == target_key:
                return val_start, val_end
            pos = skip_ws_bytes(obj_bytes, val_end, end)
            if pos < end and obj_bytes[pos] == 0x2C:  # ','
                pos += 1
                continue
            return None
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return None


def _find_wrapped_array_offset_streaming(
    stream: BinaryIO,
    *,
    obj_start_offset: int,
    container_keys: frozenset[str],
) -> int | None:
    """Stream top-level keys of a root JSON object to locate a wrapped container array offset."""
    if not container_keys:
        return None
    window = StreamingByteWindow(stream, start_offset=obj_start_offset)
    pos = window.skip_ws_from(0)
    if pos >= len(window.buf) or window.buf[pos] != 0x7B:
        return None
    window.compact(pos + 1)

    try:
        while True:
            pos = window.skip_ws_from(0)
            window.compact(pos)
            if not window.buf and not window.ensure(1):
                return None
            if window.buf[0] == 0x7D:  # '}'
                return None
            if window.buf[0] != 0x22:  # '"'
                return None
            key_end = scan_window_string_end(window, 0)
            key_bytes = bytes(window.buf[:key_end])
            key_str = str(json.loads(key_bytes.decode("utf-8")))
            window.compact(key_end)

            colon_pos = window.skip_ws_from(0)
            window.compact(colon_pos)
            if not window.buf or window.buf[0] != 0x3A:
                return None
            window.compact(1)

            val_pos = window.skip_ws_from(0)
            window.compact(val_pos)
            if not window.buf and not window.ensure(1):
                return None
            if key_str in container_keys and window.buf[0] == 0x5B:  # '['
                return window.base_offset

            val_end = scan_window_value_end(window, 0)
            window.compact(val_end)
            sep_pos = window.skip_ws_from(0)
            window.compact(sep_pos)
            if not window.buf or window.buf[0] != 0x2C:
                return None
            window.compact(1)
    except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
        return None


def _iter_ndjson_stream(stream: BinaryIO) -> Iterator[JsonByteSpan]:
    """Stream NDJSON line-by-line in O(1) RAM while quarantining malformed lines (including line 1)."""
    stream.seek(0)
    is_first = True
    while True:
        line_offset = stream.tell()
        raw_line = stream.readline()
        if not raw_line:
            break
        if is_first and raw_line.startswith(UTF8_BOM):
            raw_line = raw_line[len(UTF8_BOM) :]
            line_offset += len(UTF8_BOM)
        is_first = False
        stripped = raw_line.strip()
        if not stripped:
            continue
        leading = raw_line.find(stripped)
        abs_offset = line_offset + max(0, leading)
        try:
            decoded_text = stripped.decode("utf-8")
            parsed = json.loads(decoded_text)
            yield JsonByteSpan(
                value=parsed,
                byte_offset=abs_offset,
                byte_length=len(stripped),
                raw_bytes=stripped,
            )
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            yield JsonByteSpan(
                value=None,
                byte_offset=abs_offset,
                byte_length=len(stripped),
                raw_bytes=stripped,
                decode_error=f"Malformed NDJSON line: {exc}",
            )


def iter_json_stream_spans(
    stream: BinaryIO,
    *,
    container_keys: tuple[str, ...] = ("readings", "records", "value", "data", "items"),
) -> Result[Iterator[JsonByteSpan], DomainError]:
    """Stream JSON array, object-wrapped array, single object, or NDJSON in bounded RAM."""
    if not stream.seekable():
        return Result.fail(
            ValidationError(
                code="NON_SEEKABLE_STREAM",
                message="JSON streaming parser requires a seekable BinaryIO stream.",
                remediation_hint="Spool incoming streams into a seekable file handle before parsing.",
            )
        )
    stream.seek(0)
    prefix = peek_stream_prefix(stream, 8192)
    bom_offset = 0
    if prefix.startswith(UTF8_BOM):
        prefix = prefix[len(UTF8_BOM) :]
        bom_offset = len(UTF8_BOM)
    ws_offset = skip_ws_bytes(prefix, 0, len(prefix))
    if ws_offset >= len(prefix):
        window_ws = StreamingByteWindow(stream, start_offset=bom_offset)
        pos_ws = window_ws.skip_ws_from(0)
        if pos_ws >= len(window_ws.buf):
            return Result.ok(iter(()))
        first_byte = window_ws.buf[pos_ws]
        start_abs_offset = window_ws.base_offset + pos_ws
    else:
        first_byte = prefix[ws_offset]
        start_abs_offset = bom_offset + ws_offset

    if first_byte not in (0x5B, 0x7B):  # '[' or '{'
        return Result.fail(
            ValidationError(
                code="MALFORMED_JSON_PAYLOAD",
                message="JSON payload must start with '[' or '{'.",
                remediation_hint="Verify the Bronze file matches the configured vendor format.",
            )
        )

    if first_byte == 0x5B:  # '['
        window = StreamingByteWindow(stream, start_offset=start_abs_offset)
        window.ensure(2)
        next_pos = window.skip_ws_from(1)
        if next_pos >= len(window.buf) and not window.ensure(next_pos + 1):
            return Result.fail(
                ValidationError(
                    code="MALFORMED_JSON_PAYLOAD",
                    message="Unterminated JSON array payload.",
                    remediation_hint="Inspect Bronze file JSON syntax.",
                )
            )
        if window.buf[next_pos] != 0x5D:
            try:
                scan_window_value_end(window, next_pos)
            except ValueError as exc:
                return Result.fail(
                    ValidationError(
                        code="MALFORMED_JSON_PAYLOAD",
                        message=f"Invalid JSON array payload: {exc}",
                        remediation_hint="Inspect Bronze file JSON syntax.",
                    )
                )
        return Result.ok(iter_streaming_json_array(window))

    lines_in_prefix = [ln.strip() for ln in prefix.splitlines() if ln.strip()]
    if len(lines_in_prefix) >= 2 and lines_in_prefix[1].startswith(b"{"):
        return Result.ok(_iter_ndjson_stream(stream))

    wrapped_offset = _find_wrapped_array_offset_streaming(
        stream,
        obj_start_offset=start_abs_offset,
        container_keys=frozenset(container_keys),
    )
    if wrapped_offset is not None:
        arr_window = StreamingByteWindow(stream, start_offset=wrapped_offset)
        arr_window.ensure(2)
        return Result.ok(iter_streaming_json_array(arr_window))

    obj_window = StreamingByteWindow(stream, start_offset=start_abs_offset)
    try:
        obj_end = scan_window_value_end(obj_window, 0)
    except ValueError as exc:
        if b"\n" in prefix or b"\n" in obj_window.buf:
            return Result.ok(_iter_ndjson_stream(stream))
        return Result.fail(
            ValidationError(
                code="MALFORMED_JSON_PAYLOAD",
                message=f"Invalid JSON object payload: {exc}",
                remediation_hint="Inspect Bronze file JSON syntax.",
            )
        )

    trailing_pos = obj_window.skip_ws_from(obj_end)
    if trailing_pos < len(obj_window.buf):
        return Result.ok(_iter_ndjson_stream(stream))

    obj_bytes = bytes(obj_window.buf[:obj_end])
    try:
        parsed_obj = json.loads(obj_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        if b"\n" in obj_bytes:
            return Result.ok(_iter_ndjson_stream(stream))
        return Result.fail(
            ValidationError(
                code="MALFORMED_JSON_PAYLOAD",
                message=f"Invalid JSON object payload: {exc}",
                remediation_hint="Inspect Bronze file JSON syntax.",
            )
        )
    return Result.ok(
        iter(
            (
                JsonByteSpan(
                    value=parsed_obj,
                    byte_offset=start_abs_offset,
                    byte_length=len(obj_bytes),
                    raw_bytes=obj_bytes,
                ),
            )
        )
    )

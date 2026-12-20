"""Bounded-RAM structural JSON array iterators in native UTF-8 bytes."""

from __future__ import annotations

import json
from collections.abc import Iterator

from energy.normalizers.parsers._json_window import (
    JsonByteSpan,
    StreamingByteWindow,
    scan_json_value_end,
    scan_window_value_end,
    skip_ws_bytes,
)


def iter_streaming_json_array(window: StreamingByteWindow) -> Iterator[JsonByteSpan]:
    """Stream elements of a JSON array in O(1) RAM from a rolling window positioned at '['."""
    pos = window.skip_ws_from(0)
    if pos >= len(window.buf) or window.buf[pos] != 0x5B:
        yield JsonByteSpan(
            value=None,
            byte_offset=window.base_offset + pos,
            byte_length=0,
            decode_error="Expected '[' at start of JSON array.",
        )
        return
    window.compact(pos + 1)

    pos = window.skip_ws_from(0)
    window.compact(pos)
    if len(window.buf) > 0 and window.buf[0] == 0x5D:  # empty '[]'
        window.compact(1)
        return

    while True:
        pos = window.skip_ws_from(0)
        window.compact(pos)
        if not window.buf and not window.ensure(1):
            yield JsonByteSpan(
                value=None,
                byte_offset=window.base_offset,
                byte_length=0,
                decode_error="Unterminated JSON array (missing ']').",
            )
            return

        elem_offset = window.base_offset
        try:
            elem_end = scan_window_value_end(window, 0)
        except ValueError as exc:
            sample = bytes(window.buf[:4096])
            yield JsonByteSpan(
                value=None,
                byte_offset=elem_offset,
                byte_length=len(sample),
                raw_bytes=sample,
                decode_error=f"Malformed JSON array element: {exc}",
            )
            return

        elem_bytes = bytes(window.buf[:elem_end])
        window.compact(elem_end)

        try:
            parsed = json.loads(elem_bytes.decode("utf-8"))
            yield JsonByteSpan(
                value=parsed,
                byte_offset=elem_offset,
                byte_length=len(elem_bytes),
                raw_bytes=elem_bytes,
            )
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            yield JsonByteSpan(
                value=None,
                byte_offset=elem_offset,
                byte_length=len(elem_bytes),
                raw_bytes=elem_bytes,
                decode_error=f"Malformed JSON array element: {exc}",
            )

        sep_pos = window.skip_ws_from(0)
        window.compact(sep_pos)
        if not window.buf and not window.ensure(1):
            yield JsonByteSpan(
                value=None,
                byte_offset=window.base_offset,
                byte_length=0,
                decode_error="Unterminated JSON array (missing ']').",
            )
            return

        sep = window.buf[0]
        if sep == 0x5D:  # ']'
            window.compact(1)
            return
        if sep == 0x2C:  # ','
            window.compact(1)
            nxt = window.skip_ws_from(0)
            window.compact(nxt)
            if window.buf and window.buf[0] == 0x5D:
                yield JsonByteSpan(
                    value=None,
                    byte_offset=window.base_offset,
                    byte_length=1,
                    raw_bytes=b"]",
                    decode_error="Trailing comma in JSON array.",
                )
                return
            continue
        yield JsonByteSpan(
            value=None,
            byte_offset=window.base_offset,
            byte_length=1,
            raw_bytes=bytes(window.buf[:1]),
            decode_error=f"Expected ',' or ']' in JSON array at byte offset {window.base_offset}.",
        )
        return


def iter_json_array_byte_spans(
    buf: bytes,
    *,
    array_start: int,
    base_offset: int = 0,
    array_end: int | None = None,
) -> Iterator[JsonByteSpan]:
    """Structurally iterate elements of an in-memory JSON array in native UTF-8 bytes."""
    end = len(buf) if array_end is None else array_end
    pos = skip_ws_bytes(buf, array_start, end)
    if pos >= end or buf[pos] != 0x5B:  # '['
        raise ValueError("Expected '[' at start of JSON array")
    pos += 1
    pos = skip_ws_bytes(buf, pos, end)
    if pos < end and buf[pos] == 0x5D:  # ']'
        return

    while pos < end:
        elem_start = skip_ws_bytes(buf, pos, end)
        try:
            elem_end = scan_json_value_end(buf, elem_start, end)
        except ValueError as exc:
            sample = buf[elem_start : min(end, elem_start + 4096)]
            yield JsonByteSpan(
                value=None,
                byte_offset=base_offset + elem_start,
                byte_length=len(sample),
                raw_bytes=sample,
                decode_error=f"Malformed JSON array element: {exc}",
            )
            return
        elem_bytes = buf[elem_start:elem_end]
        try:
            parsed = json.loads(elem_bytes.decode("utf-8"))
            yield JsonByteSpan(
                value=parsed,
                byte_offset=base_offset + elem_start,
                byte_length=elem_end - elem_start,
                raw_bytes=elem_bytes,
            )
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            yield JsonByteSpan(
                value=None,
                byte_offset=base_offset + elem_start,
                byte_length=elem_end - elem_start,
                raw_bytes=elem_bytes,
                decode_error=f"Malformed JSON array element: {exc}",
            )
        pos = skip_ws_bytes(buf, elem_end, end)
        if pos >= end:
            yield JsonByteSpan(
                value=None,
                byte_offset=base_offset + end,
                byte_length=0,
                decode_error="Unterminated JSON array (missing ']').",
            )
            return
        sep = buf[pos]
        if sep == 0x2C:  # ','
            pos = skip_ws_bytes(buf, pos + 1, end)
            if pos < end and buf[pos] == 0x5D:
                yield JsonByteSpan(
                    value=None,
                    byte_offset=base_offset + pos,
                    byte_length=1,
                    raw_bytes=b"]",
                    decode_error="Trailing comma in JSON array.",
                )
                return
            continue
        if sep == 0x5D:  # ']'
            return
        yield JsonByteSpan(
            value=None,
            byte_offset=base_offset + pos,
            byte_length=1,
            raw_bytes=buf[pos : pos + 1],
            decode_error=f"Expected ',' or ']' in JSON array at byte offset {base_offset + pos}.",
        )
        return

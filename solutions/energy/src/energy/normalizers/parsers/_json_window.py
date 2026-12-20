"""Rolling bounded-RAM byte window and low-level JSON string/value structural scanners."""

from __future__ import annotations

from dataclasses import dataclass
from typing import BinaryIO

_JSON_WS_BYTES = frozenset(b" \t\r\n")
_STREAM_WINDOW_CHUNK_BYTES = 256 * 1024
_MAX_JSON_RECORD_BYTES = 16 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class JsonByteSpan:
    """Decoded JSON record paired with its exact native UTF-8 byte offset and length."""

    value: object
    byte_offset: int
    byte_length: int
    raw_bytes: bytes = b""
    decode_error: str | None = None


class StreamingByteWindow:
    """Rolling bounded byte window over a BinaryIO stream for O(1)-RAM structural scanning."""

    def __init__(
        self,
        stream: BinaryIO,
        *,
        start_offset: int = 0,
        chunk_bytes: int = _STREAM_WINDOW_CHUNK_BYTES,
        max_window_bytes: int = _MAX_JSON_RECORD_BYTES,
    ) -> None:
        self._stream = stream
        self._stream.seek(start_offset)
        self.buf = bytearray()
        self.base_offset = start_offset
        self.eof = False
        self._chunk_bytes = chunk_bytes
        self._max_window_bytes = max_window_bytes

    def ensure(self, required_len: int) -> bool:
        """Read from stream until ``len(self.buf) >= required_len`` or EOF."""
        while len(self.buf) < required_len and not self.eof:
            if len(self.buf) >= self._max_window_bytes:
                raise ValueError(
                    f"Single JSON record exceeds maximum streaming window ({self._max_window_bytes} bytes)"
                )
            to_read = min(self._chunk_bytes, self._max_window_bytes - len(self.buf))
            chunk = self._stream.read(to_read)
            if not chunk:
                self.eof = True
                break
            self.buf.extend(chunk)
        return len(self.buf) >= required_len

    def compact(self, count: int) -> None:
        if count <= 0:
            return
        del self.buf[:count]
        self.base_offset += count

    def skip_ws_from(self, pos: int) -> int:
        while True:
            while pos < len(self.buf) and self.buf[pos] in _JSON_WS_BYTES:
                pos += 1
            if pos < len(self.buf) or self.eof:
                return pos
            if not self.ensure(pos + 1):
                return pos


def skip_ws_bytes(buf: bytes | bytearray, pos: int, end: int) -> int:
    while pos < end and buf[pos] in _JSON_WS_BYTES:
        pos += 1
    return pos


def scan_json_string_end(buf: bytes | bytearray, pos: int, end: int) -> int:
    """Return index immediately after closing '"' of a JSON string starting at buf[pos] == '"'."""
    pos += 1
    while pos < end:
        b = buf[pos]
        if b == 0x5C:  # '\\'
            pos += 2
            continue
        if b == 0x22:  # '"'
            return pos + 1
        pos += 1
    raise ValueError("Unterminated JSON string literal")


def scan_json_value_end(buf: bytes | bytearray, pos: int, end: int) -> int:
    """Return byte index immediately after the JSON value starting at ``pos`` with strict stack matching."""
    pos = skip_ws_bytes(buf, pos, end)
    if pos >= end:
        raise ValueError("Unexpected end of JSON input")
    first = buf[pos]
    if first == 0x22:  # '"'
        return scan_json_string_end(buf, pos, end)
    if first in (0x7B, 0x5B):  # '{' or '['
        stack: list[int] = []
        i = pos
        while i < end:
            b = buf[i]
            if b == 0x22:  # '"'
                i = scan_json_string_end(buf, i, end)
                continue
            if b == 0x7B:  # '{'
                stack.append(0x7D)
            elif b == 0x5B:  # '['
                stack.append(0x5D)
            elif b in (0x7D, 0x5D):
                if not stack or stack.pop() != b:
                    raise ValueError("Mismatched closing delimiter in JSON structure")
                if not stack:
                    return i + 1
            i += 1
        raise ValueError("Unterminated JSON object or array")
    i = pos
    while i < end and buf[i] not in b" \t\r\n,]}":
        i += 1
    if i == pos:
        raise ValueError(f"Unexpected token 0x{first:02x} in JSON value")
    return i


def scan_window_string_end(window: StreamingByteWindow, pos: int) -> int:
    pos += 1
    while True:
        if pos >= len(window.buf) and not window.ensure(pos + 1):
            raise ValueError("Unterminated JSON string literal")
        b = window.buf[pos]
        if b == 0x5C:  # '\\'
            pos += 2
            if pos > len(window.buf):
                window.ensure(pos)
            continue
        if b == 0x22:  # '"'
            return pos + 1
        pos += 1


def scan_window_value_end(window: StreamingByteWindow, pos: int) -> int:
    pos = window.skip_ws_from(pos)
    if pos >= len(window.buf) and not window.ensure(pos + 1):
        raise ValueError("Unexpected end of JSON input")
    first = window.buf[pos]
    if first == 0x22:
        return scan_window_string_end(window, pos)
    if first in (0x7B, 0x5B):
        stack: list[int] = []
        i = pos
        while True:
            if i >= len(window.buf) and not window.ensure(i + 1):
                raise ValueError("Unterminated JSON object or array")
            b = window.buf[i]
            if b == 0x22:
                i = scan_window_string_end(window, i)
                continue
            if b == 0x7B:
                stack.append(0x7D)
            elif b == 0x5B:
                stack.append(0x5D)
            elif b in (0x7D, 0x5D):
                if not stack or stack.pop() != b:
                    raise ValueError("Mismatched closing delimiter in JSON structure")
                if not stack:
                    return i + 1
            i += 1
    i = pos
    while True:
        if i >= len(window.buf) and not window.ensure(i + 1):
            break
        if window.buf[i] in b" \t\r\n,]}":
            break
        i += 1
    if i == pos:
        raise ValueError(f"Unexpected token 0x{first:02x} in JSON value")
    return i

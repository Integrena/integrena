"""Bounded-RAM XXE/DTD-safe lxml.etree.iterparse XML streaming engine."""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import BinaryIO

from lxml import etree

from energy.normalizers.parsers._row_coercion import peek_stream_prefix
from seedwork import DomainError, Result, ValidationError

_FORBIDDEN_XML_DECL_RE = re.compile(rb"<!(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)
_MAX_XML_TEE_BYTES = 32 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class XmlRecordSpan:
    """Extracted XML leaf reading fields paired with ancestor context and exact Bronze byte span."""

    fields: dict[str, str]
    parent_fields: dict[str, str]
    byte_offset: int
    byte_length: int
    error: str | None = None


def strip_xml_ns(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _extract_elem_fields(elem: etree._Element) -> dict[str, str]:
    out: dict[str, str] = {}
    for attr_k, attr_v in elem.attrib.items():
        val = str(attr_v).strip()
        if val:
            out[strip_xml_ns(str(attr_k)).lower()] = val
    for child in elem:
        if isinstance(child.tag, str) and len(child) == 0:
            text = (child.text or "").strip()
            if text:
                out[strip_xml_ns(child.tag).lower()] = text
    return out


class _BoundedXmlTeeStream:
    """File-like wrapper passed to lxml.etree.iterparse that keeps a compactable sliding window."""

    def __init__(self, stream: BinaryIO, *, max_window_bytes: int = _MAX_XML_TEE_BYTES) -> None:
        self._stream = stream
        self._max_window_bytes = max_window_bytes
        self.buf = bytearray()
        self.base_offset = 0

    def read(self, size: int = -1) -> bytes:
        chunk = self._stream.read(size)
        if chunk:
            self.buf.extend(chunk)
            if len(self.buf) > self._max_window_bytes:
                overflow = len(self.buf) - self._max_window_bytes
                del self.buf[:overflow]
                self.base_offset += overflow
        return chunk

    def discard_up_to(self, abs_offset: int) -> None:
        drop = abs_offset - self.base_offset
        if drop > 0:
            actual = min(drop, len(self.buf))
            del self.buf[:actual]
            self.base_offset += actual


def _scan_xml_tag_close_gt(buf: bytearray, start_idx: int) -> int:
    """Scan from inside an XML start tag to its closing '>', respecting quoted attributes."""
    i = start_idx
    end_len = len(buf)
    in_quote: int | None = None
    while i < end_len:
        b = buf[i]
        if in_quote is not None:
            if b == in_quote:
                in_quote = None
        elif b in (0x22, 0x27):  # '"' or "'"
            in_quote = b
        elif b == 0x3E:  # '>'
            return i
        i += 1
    return -1


class _StreamingXmlByteSpanLocator:
    """Bounded-RAM XML element byte-span locator over a sliding tee window (skips comments/CDATA)."""

    def __init__(self, tee: _BoundedXmlTeeStream) -> None:
        self._tee = tee
        self._cursor = 0
        self._open_patterns: dict[str, re.Pattern[bytes]] = {}
        self._close_patterns: dict[str, re.Pattern[bytes]] = {}

    @property
    def cursor(self) -> int:
        return self._cursor

    def _open_pattern(self, local_tag: str) -> re.Pattern[bytes]:
        pat = self._open_patterns.get(local_tag)
        if pat is None:
            pat = re.compile(
                rb"<(?:[A-Za-z_][\w.-]*:)?" + re.escape(local_tag.encode("utf-8")) + rb"(?=[\s/>])"
            )
            self._open_patterns[local_tag] = pat
        return pat

    def _close_pattern(self, local_tag: str) -> re.Pattern[bytes]:
        pat = self._close_patterns.get(local_tag)
        if pat is None:
            pat = re.compile(
                rb"</(?:[A-Za-z_][\w.-]*:)?" + re.escape(local_tag.encode("utf-8")) + rb"\s*>"
            )
            self._close_patterns[local_tag] = pat
        return pat

    def _search_outside_comments_cdata(
        self,
        pat: re.Pattern[bytes],
        buf: bytearray,
        start_rel: int,
        end_rel: int | None = None,
    ) -> re.Match[bytes] | None:
        limit = len(buf) if end_rel is None else end_rel
        pos = start_rel
        while pos < limit:
            match = pat.search(buf, pos, limit)
            if match is None:
                return None
            comment_pos = buf.find(b"<!--", pos, match.start())
            cdata_pos = buf.find(b"<![CDATA[", pos, match.start())
            if comment_pos != -1 and (cdata_pos == -1 or comment_pos < cdata_pos):
                close_comment = buf.find(b"-->", comment_pos + 4, limit)
                if close_comment == -1:
                    return None
                pos = close_comment + 3
                continue
            if cdata_pos != -1:
                close_cdata = buf.find(b"]]>", cdata_pos + 9, limit)
                if close_cdata == -1:
                    return None
                pos = close_cdata + 3
                continue
            return match
        return None

    def _finish_span(self, base: int, start_rel: int, end_rel: int) -> tuple[int, int]:
        abs_end = base + end_rel
        self._cursor = abs_end
        self._tee.discard_up_to(abs_end)
        return base + start_rel, end_rel - start_rel

    def locate_next(self, local_tag: str) -> tuple[int, int]:
        buf = self._tee.buf
        base = self._tee.base_offset
        rel_cursor = max(0, self._cursor - base)
        open_pat = self._open_pattern(local_tag)
        open_match = self._search_outside_comments_cdata(open_pat, buf, rel_cursor)
        if open_match is None:
            return self._cursor, 0

        start_rel = open_match.start()
        gt_rel = _scan_xml_tag_close_gt(buf, open_match.end())
        if gt_rel < 0:
            return self._finish_span(base, start_rel, len(buf))
        if gt_rel > start_rel and buf[gt_rel - 1] == 0x2F:  # self-closing '/>'
            return self._finish_span(base, start_rel, gt_rel + 1)

        close_pat = self._close_pattern(local_tag)
        depth = 1
        scan_rel = gt_rel + 1
        end_len = len(buf)
        while depth > 0 and scan_rel < end_len:
            next_close = self._search_outside_comments_cdata(close_pat, buf, scan_rel)
            if next_close is None:
                return self._finish_span(base, start_rel, end_len)

            next_open = self._search_outside_comments_cdata(
                open_pat, buf, scan_rel, next_close.start()
            )
            if next_open is not None:
                nested_gt = _scan_xml_tag_close_gt(buf, next_open.end())
                if nested_gt < 0:
                    scan_rel = next_close.end()
                elif buf[nested_gt - 1] != 0x2F:
                    depth += 1
                    scan_rel = nested_gt + 1
                else:
                    scan_rel = nested_gt + 1
                continue

            depth -= 1
            scan_rel = next_close.end()
            if depth == 0:
                return self._finish_span(base, start_rel, scan_rel)

        return self._finish_span(base, start_rel, scan_rel)


def iter_xml_stream_records(
    stream: BinaryIO,
    *,
    reading_tags: frozenset[str],
    ancestor_context_keys: frozenset[str],
    vendor_label: str,
) -> Result[Iterator[XmlRecordSpan], DomainError]:
    """Stream XML readings via lxml.etree.iterparse with full DTD/XXE rejection & O(1) RAM."""
    if not stream.seekable():
        return Result.fail(
            ValidationError(
                code="NON_SEEKABLE_STREAM",
                message="XML streaming parser requires a seekable BinaryIO stream.",
                remediation_hint="Spool incoming streams into a seekable file handle before parsing.",
            )
        )
    stream.seek(0)
    head_bytes = peek_stream_prefix(stream, 8192)
    if _FORBIDDEN_XML_DECL_RE.search(head_bytes):
        return Result.fail(
            ValidationError(
                code="MALFORMED_XML_PAYLOAD",
                message=f"Rejected {vendor_label} XML containing forbidden DTD/ENTITY declaration.",
                remediation_hint="Remove <!DOCTYPE> and <!ENTITY> declarations from HES XML exports.",
            )
        )

    stream.seek(0)
    tee = _BoundedXmlTeeStream(stream)
    locator = _StreamingXmlByteSpanLocator(tee)
    try:
        context = etree.iterparse(
            tee,
            events=("start", "end"),
            resolve_entities=False,
            no_network=True,
            load_dtd=False,
        )
        first_event = next(context, None)
    except etree.XMLSyntaxError as exc:
        return Result.fail(
            ValidationError(
                code="MALFORMED_XML_PAYLOAD",
                message=f"Invalid {vendor_label} XML payload: {exc}",
                remediation_hint="Inspect Bronze XML syntax for unclosed or corrupt tags.",
            )
        )

    if first_event is not None:
        docinfo = first_event[1].getroottree().docinfo
        if docinfo.doctype or docinfo.internalDTD is not None or docinfo.externalDTD is not None:
            return Result.fail(
                ValidationError(
                    code="MALFORMED_XML_PAYLOAD",
                    message=f"Rejected {vendor_label} XML containing forbidden DTD/ENTITY declaration.",
                    remediation_hint="Remove <!DOCTYPE> and <!ENTITY> declarations from HES XML exports.",
                )
            )

    def _iter() -> Iterator[XmlRecordSpan]:
        ancestor_stack: list[dict[str, str]] = []
        child_reading_counts: list[int] = []

        def _handle_event(event: str, elem: etree._Element) -> XmlRecordSpan | None:
            if not isinstance(elem.tag, str):
                return None
            local_tag = strip_xml_ns(elem.tag)
            local_lower = local_tag.lower()

            if event == "start":
                inherited: dict[str, str] = dict(ancestor_stack[-1]) if ancestor_stack else {}
                for attr_k, attr_v in elem.attrib.items():
                    key_lower = strip_xml_ns(str(attr_k)).lower()
                    if key_lower in ancestor_context_keys:
                        val = str(attr_v).strip()
                        if val:
                            inherited[key_lower] = val
                ancestor_stack.append(inherited)
                child_reading_counts.append(0)
                return None

            own_fields = _extract_elem_fields(elem)
            has_child_readings = child_reading_counts.pop() > 0 if child_reading_counts else False
            current_context = ancestor_stack.pop() if ancestor_stack else {}

            if (
                ancestor_stack
                and local_lower in ancestor_context_keys
                and len(elem) == 0
                and elem.text
                and elem.text.strip()
            ):
                ancestor_stack[-1][local_lower] = elem.text.strip()

            emitted: XmlRecordSpan | None = None
            if local_lower in reading_tags:
                if child_reading_counts:
                    child_reading_counts[-1] += 1
                if not has_child_readings:
                    byte_offset, byte_length = locator.locate_next(local_tag)
                    emitted = XmlRecordSpan(
                        fields=own_fields,
                        parent_fields=current_context,
                        byte_offset=byte_offset,
                        byte_length=byte_length,
                    )
                elem.clear()
                parent = elem.getparent()
                if parent is not None:
                    while elem.getprevious() is not None:
                        del parent[0]
            return emitted

        if first_event is not None:
            res = _handle_event(first_event[0], first_event[1])
            if res is not None:
                yield res
        try:
            for ev, el in context:
                res = _handle_event(ev, el)
                if res is not None:
                    yield res
        except etree.XMLSyntaxError as exc:
            yield XmlRecordSpan(
                fields={},
                parent_fields={},
                byte_offset=locator.cursor,
                byte_length=0,
                error=f"Truncated or malformed {vendor_label} XML stream: {exc}",
            )

    return Result.ok(_iter())

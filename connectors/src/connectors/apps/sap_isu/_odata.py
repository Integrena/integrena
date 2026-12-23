"""Shared SAP IS-U OData v2/v4 entity-ID, pagination cursor, and entity-set helpers."""

from __future__ import annotations

import re
from collections.abc import Mapping
from urllib.parse import parse_qs, unquote, urlsplit

from seedwork import JsonDict

SAP_ENTITY_ID_KEYS: tuple[str, ...] = (
    "OrderId",
    "ServiceOrderId",
    "ServiceOrder",
    "WorkOrderId",
    "WorkOrder",
    "DeviceId",
    "Equipment",
    "Aufnr",
    "id",
    "ID",
)
ODATA_STRING_KEY_RE = re.compile(r"\((?:[A-Za-z_][A-Za-z0-9_]*=)?'((?:[^']|'')+)'\)")
ODATA_NUMERIC_KEY_RE = re.compile(r"\((?:[A-Za-z_][A-Za-z0-9_]*=)?(\d+)\)")
ENTITY_SET_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


def extract_sap_skiptoken(raw_next: object) -> str | None:
    """Extract a clean OData ``$skiptoken`` value from a nextLink URL or opaque cursor token."""
    if not isinstance(raw_next, str):
        return None
    clean = raw_next.strip()
    if not clean:
        return None
    if "://" in clean or "?" in clean or clean.startswith("/"):
        parsed = urlsplit(clean)
        query_map = parse_qs(parsed.query, keep_blank_values=False)
        for key, values in query_map.items():
            if key.lower() == "$skiptoken" and values and values[0].strip():
                return values[0].strip()
        return None
    return clean


def extract_sap_odata_entity_id(resp_json: JsonDict, headers: Mapping[str, str]) -> str | None:
    """Extract permanent SAP key from OData v2/v4 JSON payload or OData-EntityId/Location header."""
    candidates: list[JsonDict] = [resp_json]
    odata_d = resp_json.get("d")
    if isinstance(odata_d, dict):
        candidates.insert(0, odata_d)
    for source in candidates:
        for key in SAP_ENTITY_ID_KEYS:
            val = source.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
            if isinstance(val, int) and not isinstance(val, bool):
                return str(val)

    for header_name in ("odata-entityid", "location"):
        header_val = next(
            (v.strip() for k, v in headers.items() if k.lower() == header_name and v.strip()),
            None,
        )
        if not header_val:
            continue
        str_match = ODATA_STRING_KEY_RE.search(header_val)
        if str_match is not None:
            decoded = unquote(str_match.group(1)).replace("''", "'").strip()
            if decoded:
                return decoded
        num_match = ODATA_NUMERIC_KEY_RE.search(header_val)
        if num_match is not None:
            return num_match.group(1)
    return None


__all__ = [
    "ENTITY_SET_RE",
    "SAP_ENTITY_ID_KEYS",
    "extract_sap_odata_entity_id",
    "extract_sap_skiptoken",
]

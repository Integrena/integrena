"""Industry-agnostic Sync-200 / Async-202 REST wire query contracts (Root 2)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol

from seedwork import DomainError, JsonDict, Result


class WireQueryResponseKind(StrEnum):
    """Discriminated wire outcome returned by a sync-or-async REST query endpoint."""

    SYNC_DATA = "SYNC_DATA"
    ASYNC_ACCEPTED = "ASYNC_ACCEPTED"


@dataclass(frozen=True)
class WireQueryRequest:
    """Domain-agnostic parameters for one on-demand REST wire query."""

    target_id: str
    resource_code: str
    destination: str
    start_utc: datetime | None = None
    end_utc: datetime | None = None
    timeout_seconds: float = 30.0
    auth_headers: Mapping[str, str] | None = None


@dataclass(frozen=True)
class WireQueryResponse:
    """Raw bytes (for Bronze WORM) plus either sync JSON records or an async 202 job ID."""

    raw_bytes: bytes
    records: tuple[JsonDict, ...] = ()
    is_partial: bool = False
    response_kind: WireQueryResponseKind = WireQueryResponseKind.SYNC_DATA
    async_job_id: str | None = None
    http_status_code: int = 200
    request_payload_json: JsonDict | None = None
    response_payload_json: JsonDict | None = None


class RestWireQueryClientPort(Protocol):
    """OCP Root-2 wire client contract for vendor sync/async REST queries (zero vertical models)."""

    @property
    def vendor_key(self) -> str: ...

    async def execute_query(
        self,
        *,
        base_url: str,
        request: WireQueryRequest,
    ) -> Result[WireQueryResponse, DomainError]: ...


class BatchKeyLookupClientPort(Protocol):
    """OCP Root-2 wire client contract for keyed batch lookups returning plain JSON dicts."""

    async def fetch_records_by_keys(
        self,
        keys: tuple[str, ...],
        *,
        correlation_id: str,
    ) -> Result[dict[str, JsonDict], DomainError]: ...


__all__ = [
    "BatchKeyLookupClientPort",
    "RestWireQueryClientPort",
    "WireQueryRequest",
    "WireQueryResponse",
    "WireQueryResponseKind",
]

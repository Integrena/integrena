"""Pure SRP unit tests for http_client.json_fetch.execute_json_fetch."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping

import pytest

from http_client import HttpClientPort, HttpResponseSnapshot, execute_json_fetch
from seedwork import DomainError, JsonDict, Result


class _StubHttpClient(HttpClientPort):
    def __init__(
        self,
        *,
        status_code: int = 200,
        body_bytes: bytes = b'[{"ok": true}]',
        delay_seconds: float = 0.0,
    ) -> None:
        self._status = status_code
        self._body = body_bytes
        self._delay = delay_seconds
        self.last_headers: dict[str, str] = {}

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        json_body: JsonDict | None = None,
        content: bytes | None = None,
        content_factory: Callable[[], bytes] | None = None,
        params: Mapping[str, str] | None = None,
    ) -> Result[HttpResponseSnapshot, DomainError]:
        _ = (method, json_body, content, content_factory, params)
        self.last_headers = dict(headers or {})
        if self._delay > 0:
            await asyncio.sleep(self._delay)
        return Result.ok(
            HttpResponseSnapshot(
                status_code=self._status,
                headers={"content-type": "application/json"},
                body_bytes=self._body,
                url=url,
                attempts=1,
            )
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_execute_json_fetch_parses_json_array_preserves_raw_bytes() -> None:
    client = _StubHttpClient(body_bytes=b'[{"id":1}]')
    res = await execute_json_fetch(
        http_client=client,
        method="POST",
        endpoint_url="https://upstream.example/api/items",
        target_label="Upstream API",
        error_code_prefix="UPSTREAM",
        json_body={"query": "all"},
        auth_headers={"Authorization": "Bearer secret-tok"},
    )
    assert res.is_ok
    receipt = res.unwrap()
    assert receipt.status_code == 200
    assert receipt.raw_bytes == b'[{"id":1}]'
    assert receipt.parsed_json == [{"id": 1}]
    assert client.last_headers["Authorization"] == "Bearer secret-tok"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_execute_json_fetch_maps_non_2xx_to_domain_error() -> None:
    client = _StubHttpClient(status_code=503, body_bytes=b'{"error":"busy"}')
    res = await execute_json_fetch(
        http_client=client,
        method="POST",
        endpoint_url="https://upstream.example/api/items",
        target_label="Upstream API",
        error_code_prefix="UPSTREAM",
    )
    assert res.is_err
    assert res.unwrap_err().retryable is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_execute_json_fetch_enforces_timeout() -> None:
    client = _StubHttpClient(delay_seconds=0.5)
    res = await execute_json_fetch(
        http_client=client,
        method="POST",
        endpoint_url="https://upstream.example/api/items",
        target_label="Upstream API",
        error_code_prefix="UPSTREAM",
        timeout_seconds=0.02,
    )
    assert res.is_err
    assert res.unwrap_err().code == "UPSTREAM_TIMEOUT"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_execute_json_fetch_rejects_malformed_json() -> None:
    client = _StubHttpClient(body_bytes=b"not-json")
    res = await execute_json_fetch(
        http_client=client,
        method="GET",
        endpoint_url="https://upstream.example/api/items",
        target_label="Upstream API",
        error_code_prefix="UPSTREAM",
    )
    assert res.is_err
    assert res.unwrap_err().code == "UPSTREAM_INVALID_JSON"

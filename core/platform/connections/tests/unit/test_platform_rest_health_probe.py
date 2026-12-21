"""Unit tests for GenericRestDiscoveryConnector connection health probes."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping

import pytest

from connections import GenericRestDiscoveryConnector
from http_client import HttpResponseSnapshot
from seedwork import DomainError, JsonDict, Result, TransientError, ValidationError


class _StubHttpClient:
    def __init__(self, responses: dict[str, Result[HttpResponseSnapshot, DomainError]]) -> None:
        self._responses = responses
        self.calls: list[tuple[str, str, Mapping[str, str] | None]] = []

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
        _ = (headers, json_body, content, content_factory)
        self.calls.append((method, url, params))
        res = self._responses.get(url)
        if res is None:
            return Result.ok(
                HttpResponseSnapshot(
                    status_code=404,
                    headers={},
                    body_bytes=b"not found",
                    url=url,
                    attempts=1,
                )
            )
        return res


def _json_snap(url: str, payload: object, status_code: int = 200) -> HttpResponseSnapshot:
    return HttpResponseSnapshot(
        status_code=status_code,
        headers={"content-type": "application/json"},
        body_bytes=json.dumps(payload).encode("utf-8"),
        url=url,
        attempts=1,
    )


@pytest.mark.unit
@pytest.mark.parametrize("status_code", [404, 405])
async def test_connection_probe_falls_back_to_scoped_base_never_root_health(
    status_code: int,
) -> None:
    client = _StubHttpClient(
        {
            "http://localhost:9100/enterprise/health": Result.ok(
                _json_snap(
                    "http://localhost:9100/enterprise/health",
                    {"error": "NOT_FOUND"},
                    status_code=status_code,
                )
            ),
            "http://localhost:9100/health": Result.ok(
                _json_snap("http://localhost:9100/health", {"status": "ok"})
            ),
            "http://localhost:9100/enterprise": Result.ok(
                _json_snap("http://localhost:9100/enterprise", {"status": "ok"})
            ),
        }
    )
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.test_connection("http://localhost:9100/enterprise")
    assert res.is_ok
    assert "HTTP 200 OK" in res.unwrap()
    assert [url for _, url, _ in client.calls] == [
        "http://localhost:9100/enterprise/health",
        "http://localhost:9100/enterprise",
    ]


@pytest.mark.unit
@pytest.mark.parametrize("status_code", [400, 401, 403, 408, 429, 500, 502, 503, 504])
async def test_connection_probe_fails_fast_on_non_fallback_http_status(
    status_code: int,
) -> None:
    client = _StubHttpClient(
        {
            "http://localhost:9100/cis/sap-isu/health": Result.ok(
                _json_snap(
                    "http://localhost:9100/cis/sap-isu/health",
                    {"error": "UNAVAILABLE"},
                    status_code=status_code,
                )
            ),
            "http://localhost:9100/health": Result.ok(
                _json_snap("http://localhost:9100/health", {"status": "ok"})
            ),
            "http://localhost:9100/cis/sap-isu": Result.ok(
                _json_snap("http://localhost:9100/cis/sap-isu", {"status": "ok"})
            ),
        }
    )
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.test_connection("http://localhost:9100/cis/sap-isu")
    assert res.is_err
    assert res.unwrap_err().code == f"HTTP_{status_code}"
    assert [url for _, url, _ in client.calls] == ["http://localhost:9100/cis/sap-isu/health"]


@pytest.mark.unit
async def test_connection_probe_fails_fast_on_validation_error() -> None:
    url = "https://erp.example.com/api/health"
    client = _StubHttpClient(
        {url: Result.fail(ValidationError(code="SSRF_BLOCKED", message="blocked target"))}
    )
    res = await GenericRestDiscoveryConnector(client).test_connection("https://erp.example.com/api")
    assert res.is_err
    assert res.unwrap_err().code == "SSRF_BLOCKED"
    assert [called_url for _, called_url, _ in client.calls] == [url]


@pytest.mark.unit
async def test_connection_probe_fails_fast_on_transport_error() -> None:
    url = "https://erp.example.com/api/health"
    client = _StubHttpClient(
        {
            url: Result.fail(
                TransientError(
                    code="HTTP_TIMEOUT",
                    message="probe timed out",
                    remediation_hint="Check network latency.",
                )
            ),
            "https://erp.example.com/api": Result.ok(
                _json_snap("https://erp.example.com/api", {"status": "ok"})
            ),
        }
    )
    res = await GenericRestDiscoveryConnector(client).test_connection("https://erp.example.com/api")
    assert res.is_err
    assert res.unwrap_err().code == "HTTP_TIMEOUT"
    assert [called_url for _, called_url, _ in client.calls] == [url]


@pytest.mark.unit
async def test_connection_probe_rejects_malformed_or_userinfo_endpoint_urls() -> None:
    client = _StubHttpClient({})
    connector = GenericRestDiscoveryConnector(client)
    for bad_url, expected_code in (
        ("not-a-url", "INVALID_ENDPOINT_URL"),
        ("ftp://erp.example.com/api", "INVALID_ENDPOINT_URL"),
        ("https://user:secret@erp.example.com/api", "EMBEDDED_URL_CREDENTIALS"),
    ):
        res = await connector.test_connection(bad_url)
        assert res.is_err
        assert res.unwrap_err().code == expected_code
    assert client.calls == []

"""Unit tests for GenericRestDiscoveryConnector entity batch fetching and cursor invariants."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping

import pytest

from connections import GenericRestDiscoveryConnector
from http_client import HttpResponseSnapshot
from seedwork import DomainError, JsonDict, Result, ValidationError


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
async def test_fetch_entity_batch_parses_cursor_page() -> None:
    url = "http://localhost:9100/api/discovery/entities/Widgets"
    client = _StubHttpClient(
        {
            url: Result.ok(
                _json_snap(
                    url,
                    {
                        "entity": "Widgets",
                        "next_cursor": "2026-12-09T12:00:00+00:00",
                        "records": [{"widget_id": "W-1001"}],
                    },
                )
            )
        }
    )
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.fetch_entity_batch(
        "http://localhost:9100/api",
        entity_name="Widgets",
        cursor="prev-cursor",
    )
    assert res.is_ok
    page = res.unwrap()
    assert len(page.records) == 1
    assert page.next_cursor == "2026-12-09T12:00:00+00:00"
    assert page.has_more is True
    assert client.calls[0][2] == {"cursor": "prev-cursor"}


@pytest.mark.unit
async def test_fetch_entity_batch_respects_explicit_has_more_false() -> None:
    url = "http://localhost:9100/api/discovery/entities/Widgets"
    client = _StubHttpClient(
        {
            url: Result.ok(
                _json_snap(
                    url,
                    {
                        "entity": "Widgets",
                        "next_cursor": "2026-12-09T12:05:00+00:00",
                        "has_more": False,
                        "records": [{"widget_id": "W-1001"}],
                    },
                )
            )
        }
    )
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.fetch_entity_batch(
        "http://localhost:9100/api",
        entity_name="Widgets",
        cursor="prev-cursor",
    )
    assert res.is_ok
    assert res.unwrap().has_more is False


@pytest.mark.unit
@pytest.mark.parametrize(
    "bad_entity",
    [
        ".",
        "..",
        "%2e%2e",
        "../admin/secrets",
        "entities/widgets",
        "widgets?dump=true",
        "widgets#frag",
        "a\\b",
        "widgets\r\nHost: evil",
        "widgets\x00",
        "widgets;drop",
        "a" * 129,
    ],
)
async def test_fetch_entity_batch_rejects_path_traversal_entity_names(bad_entity: str) -> None:
    client = _StubHttpClient({})
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.fetch_entity_batch(
        "https://erp.example.com/api",
        entity_name=bad_entity,
    )
    assert res.is_err
    err = res.unwrap_err()
    assert isinstance(err, ValidationError)
    assert err.code == "INVALID_ENTITY_NAME"
    assert client.calls == []


@pytest.mark.unit
async def test_fetch_entity_batch_drops_non_dict_records_safely() -> None:
    url = "https://erp.example.com/api/discovery/entities/Widgets"
    client = _StubHttpClient(
        {
            url: Result.ok(
                _json_snap(
                    url,
                    {
                        "entity": "Widgets",
                        "records": [{"widget_id": "W-1"}, "corrupt-row", 42],
                    },
                )
            )
        }
    )
    connector = GenericRestDiscoveryConnector(client)
    res = await connector.fetch_entity_batch("https://erp.example.com/api", entity_name="Widgets")
    assert res.is_ok
    assert res.unwrap().records == ({"widget_id": "W-1"},)


@pytest.mark.unit
async def test_fetch_entity_batch_clamps_has_more_when_cursor_stalls() -> None:
    url = "https://erp.example.com/api/discovery/entities/Widgets"
    client = _StubHttpClient(
        {
            url: Result.ok(
                _json_snap(
                    url,
                    {
                        "entity": "Widgets",
                        "next_cursor": "same-cursor",
                        "has_more": True,
                        "records": [{"widget_id": "W-1"}],
                    },
                )
            )
        }
    )
    res = await GenericRestDiscoveryConnector(client).fetch_entity_batch(
        "https://erp.example.com/api",
        entity_name="Widgets",
        cursor="  same-cursor  ",
    )
    assert res.is_ok
    assert res.unwrap().has_more is False
    assert client.calls[0][2] == {"cursor": "same-cursor"}

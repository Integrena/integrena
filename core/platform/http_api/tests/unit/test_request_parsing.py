"""Pure unit tests for http_api.request_parsing.read_json_object_body."""

from __future__ import annotations

import pytest
from starlette.requests import Request
from starlette.types import Message

from http_api import JsonBodyParseErrorCode, read_json_object_body
from seedwork import PayloadTooLargeError, ValidationError


def _make_request(chunks: list[bytes]) -> Request:
    iterator = iter(chunks)

    async def _receive() -> Message:
        try:
            body = next(iterator)
        except StopIteration:
            return {"type": "http.request", "body": b"", "more_body": False}
        return {"type": "http.request", "body": body, "more_body": True}

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/api/v1/external/ingest",
        "headers": [(b"content-type", b"application/json")],
    }
    return Request(scope, _receive)


@pytest.mark.asyncio
async def test_read_json_object_body_parses_valid_object() -> None:
    req = _make_request([b'{"requestId":"REQ-1",', b'"items":[]}'])
    res = await read_json_object_body(req)
    assert res.is_ok
    assert res.unwrap() == {"requestId": "REQ-1", "items": []}


@pytest.mark.asyncio
async def test_read_json_object_body_rejects_empty_body() -> None:
    req = _make_request([b"   "])
    res = await read_json_object_body(req)
    assert res.is_err
    err = res.unwrap_err()
    assert isinstance(err, ValidationError)
    assert err.code == JsonBodyParseErrorCode.INVALID_REQUEST_BODY.value


@pytest.mark.asyncio
async def test_read_json_object_body_rejects_malformed_json_as_validation_error() -> None:
    req = _make_request([b"{bad json"])
    res = await read_json_object_body(req)
    assert res.is_err
    err = res.unwrap_err()
    assert isinstance(err, ValidationError)
    assert err.code == JsonBodyParseErrorCode.INVALID_REQUEST_BODY.value


@pytest.mark.asyncio
async def test_read_json_object_body_rejects_non_object_json() -> None:
    req = _make_request([b"[1, 2, 3]"])
    res = await read_json_object_body(req)
    assert res.is_err
    assert isinstance(res.unwrap_err(), ValidationError)


@pytest.mark.asyncio
async def test_read_json_object_body_enforces_max_bytes_ceiling() -> None:
    req = _make_request([b'{"data":"' + (b"x" * 100) + b'"}'])
    res = await read_json_object_body(req, max_bytes=32)
    assert res.is_err
    err = res.unwrap_err()
    assert isinstance(err, PayloadTooLargeError)
    assert err.code == JsonBodyParseErrorCode.REQUEST_BODY_TOO_LARGE.value

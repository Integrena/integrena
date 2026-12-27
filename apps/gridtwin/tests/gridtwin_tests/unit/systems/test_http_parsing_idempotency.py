"""Unit tests for systems/common IdempotencyTracker, HTTP request parsing & ASGI transport."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from gridtwin.chaos import ChaosEngine, ChaosPolicy, FaultMode
from gridtwin.systems.common import (
    AsgiHttpClientAdapter,
    IdempotencyTracker,
    evaluate_rest_chaos_response,
    parse_iso_utc,
    parse_json_object,
    parse_non_negative_int,
    validate_bronze_prefix,
    validate_safe_key_segment,
)


@pytest.mark.unit
async def test_idempotency_tracker_single_flight_blocks_concurrent_waiters_until_commit() -> None:
    tracker = IdempotencyTracker()
    started = asyncio.Event()
    proceed = asyncio.Event()

    async def _owner() -> str:
        res = await tracker.reserve(idempotency_key="same-key", prefix="req")
        assert not res.is_duplicate
        started.set()
        await proceed.wait()
        await tracker.commit(idempotency_key="same-key", ack_id=res.ack_id)
        return res.ack_id

    async def _waiter() -> tuple[str, bool]:
        await started.wait()
        res = await tracker.reserve(idempotency_key="same-key", prefix="req")
        return res.ack_id, res.is_duplicate

    owner_task = asyncio.create_task(_owner())
    waiter_tasks = [asyncio.create_task(_waiter()) for _ in range(5)]
    await started.wait()
    await asyncio.sleep(0)
    assert all(not wt.done() for wt in waiter_tasks)
    proceed.set()
    owner_ack = await owner_task
    waiter_results = await asyncio.gather(*waiter_tasks)

    assert owner_ack == "req-000001"
    assert all(ack == "req-000001" and is_dup for ack, is_dup in waiter_results)
    assert tracker.duplicate_attempts == 5
    assert tracker.seen_keys == {"same-key": "req-000001"}


@pytest.mark.unit
async def test_idempotency_tracker_release_on_failure_allows_retry_checks_owner() -> None:
    tracker = IdempotencyTracker()
    first = await tracker.reserve(idempotency_key="k-fail", prefix="req")
    assert not first.is_duplicate
    await tracker.release_on_failure(idempotency_key="k-fail", ack_id="req-999999")
    await tracker.release_on_failure(idempotency_key="", ack_id=first.ack_id)
    await tracker.release_on_failure(idempotency_key="k-fail", ack_id=first.ack_id)
    second = await tracker.reserve(idempotency_key="k-fail", prefix="req")
    assert not second.is_duplicate
    assert second.ack_id == "req-000002"
    await tracker.commit(idempotency_key="k-fail", ack_id=second.ack_id)
    assert tracker.seen_keys == {"k-fail": "req-000002"}


@pytest.mark.unit
def test_evaluate_rest_chaos_response_covers_all_fault_modes() -> None:
    engine = ChaosEngine(
        ChaosPolicy(
            retry_after_seconds=30,
            scripted_sequence=(
                FaultMode.UNAVAILABLE_503,
                FaultMode.MALFORMED_BODY,
                FaultMode.VENDOR_ERROR,
                FaultMode.ALLOW,
            ),
        )
    )
    r503 = evaluate_rest_chaos_response(
        engine, vendor_label="ZONOS", extra_error_fields={"success": False}
    )
    assert r503 is not None
    assert r503.status_code == 503
    assert r503.headers["Retry-After"] == "30"
    assert b'"success":false' in r503.body

    r_mal = evaluate_rest_chaos_response(engine, vendor_label="ZONOS")
    assert r_mal is not None
    assert r_mal.status_code == 200
    assert b"{malformed-zonos-json" in r_mal.body

    r_err = evaluate_rest_chaos_response(
        engine, vendor_label="ZONOS", extra_error_fields={"success": False}
    )
    assert r_err is not None
    assert r_err.status_code == 422
    assert b"ZONOS_VENDOR_ERROR" in r_err.body

    assert evaluate_rest_chaos_response(engine, vendor_label="ZONOS") is None


@pytest.mark.unit
async def test_parse_json_object_enforces_size_limit_utf8_dict_root() -> None:
    app = FastAPI()

    @app.post("/echo")
    async def echo(request: Request) -> Response:
        res = await parse_json_object(request, max_bytes=32)
        if res.is_err:
            return res.unwrap_err()
        return JSONResponse(status_code=200, content=res.unwrap())

    async with AsgiHttpClientAdapter(app) as client:
        oversize = (
            await client.request("POST", "/echo", content=b'{"x":"' + b"a" * 64 + b'"}')
        ).unwrap()
        assert oversize.status_code == 413
        non_dict = (await client.request("POST", "/echo", content=b"[1, 2, 3]")).unwrap()
        assert non_dict.status_code == 400
        bad_utf8 = (await client.request("POST", "/echo", content=b"\xff\xfe")).unwrap()
        assert bad_utf8.status_code == 400
        valid = (await client.request("POST", "/echo", content=b'{"ok":true}')).unwrap()
        assert valid.status_code == 200


@pytest.mark.unit
def test_parse_iso_utc_handles_default_offset_rejections() -> None:
    fallback = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    assert parse_iso_utc(None, field_name="ts", default=fallback).unwrap() == fallback
    assert parse_iso_utc("2026-06-01T05:30:00+05:30", field_name="ts").unwrap() == fallback
    for invalid in (None, "", "   ", 123, "not-a-date", "2026-06-01T00:00:00"):
        res = parse_iso_utc(invalid, field_name="ts")
        assert res.is_err
        assert res.unwrap_err().status_code == 400


@pytest.mark.unit
@pytest.mark.parametrize("raw", [None, True, False, -1, 1.5, "10"])
def test_parse_non_negative_int_rejects_invalid_values(raw: object) -> None:
    res = parse_non_negative_int(raw, field_name="recordCount")
    assert res.is_err
    assert res.unwrap_err().status_code == 400


@pytest.mark.unit
def test_safe_key_validators_block_cwe22_traversal_segments() -> None:
    assert validate_safe_key_segment("slice_001-a.b", field_name="sliceId").is_ok
    for bad in ("", ".", "..", "../secret", "a/b", "a\\b", "bad\x00key"):
        assert validate_safe_key_segment(bad, field_name="sliceId").is_err
    assert validate_bronze_prefix("bronze/landis_gyr/") == "bronze/landis_gyr"
    for bad_prefix in ("", "../escape", "bronze/../etc", "bronze\\win"):
        with pytest.raises(ValueError, match="bronze_prefix"):
            validate_bronze_prefix(bad_prefix)


@pytest.mark.unit
async def test_asgi_http_client_adapter_fails_closed_after_aclose() -> None:
    app = FastAPI()
    adapter = AsgiHttpClientAdapter(app)
    await adapter.aclose()
    res = await adapter.request("GET", "http://simulator.local/ping")
    assert res.is_err
    assert res.unwrap_err().code == "SIMULATOR_HTTP_CLIENT_CLOSED"


@pytest.mark.unit
async def test_asgi_http_client_adapter_rejects_ambiguous_body_infinite_retry_after() -> None:
    app = FastAPI()

    @app.get("/inf-retry")
    async def inf_retry() -> Response:
        return Response(status_code=429, headers={"Retry-After": "inf"})

    async with AsgiHttpClientAdapter(app) as client:
        ambiguous = await client.request("POST", "/inf-retry", json_body={"a": 1}, content=b"raw")
        assert ambiguous.is_err
        assert ambiguous.unwrap_err().code == "SIMULATOR_HTTP_AMBIGUOUS_BODY"
        resp = (await client.request("GET", "/inf-retry")).unwrap()
        assert resp.retry_after_seconds is None

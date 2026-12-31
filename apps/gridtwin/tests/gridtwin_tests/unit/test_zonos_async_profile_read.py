"""Unit tests for GridTwin ZONOS async 202 Sync ACK & signed webhook callback modes."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping

import httpx
import pytest

from connectors.apps.zonos.entities.profiles import (
    ZONOS_HESDB_PROFILE_READ_PATH,
    ZONOS_METER_PROFILE_READ_PATH,
)
from gridtwin.systems.hes.zonos._async_callback import ZonosAsyncCallbackMode
from gridtwin.systems.hes.zonos.server import create_zonos_simulator_app
from security import HmacSha256Signer

_SECRET = "test-zonos-hmac-secret-123"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_zonos_hesdb_meter_async_mode_returns_202_dispatches_signed_callbacks() -> None:
    app, state = create_zonos_simulator_app()
    captured: list[tuple[str, bytes, Mapping[str, str]]] = []
    two_delivered = asyncio.Event()

    async def _fake_sender(url: str, body: bytes, headers: Mapping[str, str]) -> int:
        captured.append((url, body, dict(headers)))
        if len(captured) >= 2:
            two_delivered.set()
        return 202

    state.async_scheduler.sender = _fake_sender
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://zonos.test") as client:
        cfg_resp = await client.put(
            "/twin/async-profile-config",
            json={
                "mode": ZonosAsyncCallbackMode.NORMAL.value,
                "callback_url": "http://api.test/api/v1/ingress/gridtwin-zonos-profile-callbacks",
                "callback_secret": _SECRET,
                "delay_seconds": 0.0,
            },
        )
        assert cfg_resp.status_code == 200
        assert cfg_resp.json()["has_secret"] is True

        # Both HESDB and Meter reads return HTTP 202 Sync ACK and dispatch signed callbacks.
        hesdb = await client.post(
            ZONOS_HESDB_PROFILE_READ_PATH,
            json={"deviceId": "Z-MTR-1", "profileObis": "1-0:94.91.0*255"},
        )
        assert hesdb.status_code == 202
        hesdb_job_id = str(hesdb.json()["hesJobId"])
        assert hesdb_job_id.startswith("zonos_job_")

        meter = await client.post(
            ZONOS_METER_PROFILE_READ_PATH,
            json={"deviceId": "Z-MTR-1", "profileObis": "1-0:94.91.0*255"},
        )
        assert meter.status_code == 202
        meter_job_id = str(meter.json()["hesJobId"])
        assert meter_job_id.startswith("zonos_job_")

        await asyncio.wait_for(two_delivered.wait(), timeout=2.0)

    assert len(captured) == 2
    by_event = {hdr["X-Event-Type"]: (url, body, hdr) for url, body, hdr in captured}
    assert "profile.read.instantaneous.hesdb.response" in by_event
    assert "profile.read.instantaneous.meter.response" in by_event

    signer = HmacSha256Signer()
    for event_type, expected_job_id in (
        ("profile.read.instantaneous.hesdb.response", hesdb_job_id),
        ("profile.read.instantaneous.meter.response", meter_job_id),
    ):
        url, body, headers = by_event[event_type]
        assert url.endswith("/api/v1/ingress/gridtwin-zonos-profile-callbacks")
        parsed = json.loads(body.decode("utf-8"))
        assert parsed["hesJobId"] == expected_job_id
        assert parsed["vendor"] == "zonos"
        assert isinstance(parsed["envelopes"], list) and parsed["envelopes"][0]["success"] is True
        expected_sig = signer.sign(
            secret=_SECRET.encode("utf-8"),
            payload=body,
            timestamp_unix=int(headers["X-Integrena-Timestamp"]),
        ).unwrap()
        assert headers["X-Integrena-Signature"] == f"sha256={expected_sig}"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_zonos_async_duplicate_error_drop_modes() -> None:
    app, state = create_zonos_simulator_app()
    captured: list[tuple[bytes, Mapping[str, str]]] = []

    async def _fake_sender(_url: str, body: bytes, headers: Mapping[str, str]) -> int:
        captured.append((body, dict(headers)))
        return 202

    state.async_scheduler.sender = _fake_sender
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://zonos.test") as client:
        await client.put(
            "/twin/async-profile-config",
            json={
                "mode": ZonosAsyncCallbackMode.DUPLICATE.value,
                "callback_url": "http://api.test/cb",
                "callback_secret": _SECRET,
                "delay_seconds": 0.0,
            },
        )
        r_dup = await client.post(
            ZONOS_METER_PROFILE_READ_PATH,
            json={"deviceId": "Z-MTR-2", "profileObis": "1-0:98.1.0*255"},
        )
        assert r_dup.status_code == 202
        for _ in range(30):
            if len(captured) >= 2:
                break
            await asyncio.sleep(0.05)
        assert len(captured) == 2
        assert captured[0][1]["X-Idempotency-Key"] != captured[1][1]["X-Idempotency-Key"]
        assert captured[0][1]["X-Event-Type"] == "profile.read.billing.meter.response"

        captured.clear()
        await client.put(
            "/twin/async-profile-config",
            json={"mode": ZonosAsyncCallbackMode.DROP_FOR_EXPIRY.value},
        )
        r_drop = await client.post(
            ZONOS_HESDB_PROFILE_READ_PATH,
            json={"deviceId": "Z-MTR-3", "profileObis": "1-0:94.91.0*255"},
        )
        assert r_drop.status_code == 202
        await asyncio.sleep(0.1)
        assert len(captured) == 0

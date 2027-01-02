"""Pure SRP unit tests for read-only ZONOS HESDB and live-meter profile connector."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import UTC, datetime

import pytest

from connectors.apps.zonos.entities.profiles import (
    ZONOS_DESTINATION_HESDB,
    ZONOS_DESTINATION_METER,
    ZONOS_HESDB_PROFILE_READ_PATH,
    ZONOS_METER_PROFILE_READ_PATH,
    ZONOS_VENDOR_KEY,
    ZonosProfileClient,
    ZonosProfileReadRequest,
    ZonosProfileReadResponseKind,
    fetch_hesdb_profile,
    fetch_meter_profile,
)
from connectors.runtime.rest_query import WireQueryRequest, WireQueryResponseKind
from http_client import HttpClientPort, HttpResponseSnapshot
from seedwork import DomainError, JsonDict, Result


class _RecordingHttpClient(HttpClientPort):
    def __init__(self, *, status_code: int = 200, body_bytes: bytes = b"[]") -> None:
        self._status = status_code
        self._body = body_bytes
        self.last_url: str = ""
        self.last_json: JsonDict | None = None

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
        _ = (method, headers, content, content_factory, params)
        self.last_url = url
        self.last_json = json_body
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
async def test_fetch_hesdb_profile_posts_window_returns_envelopes() -> None:
    client = _RecordingHttpClient(body_bytes=b'[{"success": true, "value": []}]')
    req = ZonosProfileReadRequest(
        hes_device_id="ZONOS-MTR-01",
        profile_obis_canonical="1-0:98.1.0*255",
        start_utc=datetime(2026, 10, 1, 0, 0, tzinfo=UTC),
        end_utc=datetime(2026, 11, 1, 0, 0, tzinfo=UTC),
    )
    res = await fetch_hesdb_profile(
        base_url="https://zonos.utility.local",
        http_client=client,
        request=req,
    )
    assert res.is_ok
    assert client.last_url == f"https://zonos.utility.local{ZONOS_HESDB_PROFILE_READ_PATH}"
    assert client.last_json == {
        "deviceId": "ZONOS-MTR-01",
        "profileObis": "1-0:98.1.0*255",
        "fromUtc": "2026-10-01T00:00:00Z",
        "toUtc": "2026-11-01T00:00:00Z",
    }
    assert res.unwrap().envelopes == ({"success": True, "value": []},)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_fetch_meter_profile_omits_window_when_none() -> None:
    client = _RecordingHttpClient(body_bytes=b'[{"success": true, "value": []}]')
    req = ZonosProfileReadRequest(
        hes_device_id="ZONOS-MTR-01",
        profile_obis_canonical="1-0:94.91.0*255",
    )
    res = await fetch_meter_profile(
        base_url="https://zonos.utility.local",
        http_client=client,
        request=req,
    )
    assert res.is_ok
    assert client.last_url == f"https://zonos.utility.local{ZONOS_METER_PROFILE_READ_PATH}"
    assert client.last_json == {
        "deviceId": "ZONOS-MTR-01",
        "profileObis": "1-0:94.91.0*255",
    }


@pytest.mark.unit
@pytest.mark.asyncio
async def test_fetch_hesdb_profile_rejects_non_array_json_envelope() -> None:
    client = _RecordingHttpClient(body_bytes=b'{"success": true}')
    req = ZonosProfileReadRequest(
        hes_device_id="ZONOS-MTR-01",
        profile_obis_canonical="1-0:98.1.0*255",
    )
    res = await fetch_hesdb_profile(
        base_url="https://zonos.utility.local",
        http_client=client,
        request=req,
    )
    assert res.is_err
    assert res.unwrap_err().code == "ZONOS_PROFILE_READ_INVALID_ENVELOPE"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_fetch_meter_profile_parses_202_async_ack_with_hes_job_id() -> None:
    client = _RecordingHttpClient(
        status_code=202,
        body_bytes=b'{"status": "ACCEPTED", "hesJobId": "zonos-job-42"}',
    )
    req = ZonosProfileReadRequest(
        hes_device_id="ZONOS-MTR-01",
        profile_obis_canonical="1-0:98.1.0*255",
    )
    res = await fetch_meter_profile(
        base_url="https://zonos.utility.local",
        http_client=client,
        request=req,
    )
    assert res.is_ok
    out = res.unwrap()
    assert out.status_code == 202
    assert out.response_kind is ZonosProfileReadResponseKind.ASYNC_ACCEPTED
    assert out.hes_job_id == "zonos-job-42"
    assert out.envelopes == ()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_fetch_meter_profile_rejects_202_ack_missing_job_id() -> None:
    client = _RecordingHttpClient(status_code=202, body_bytes=b'{"status": "ACCEPTED"}')
    req = ZonosProfileReadRequest(
        hes_device_id="ZONOS-MTR-01",
        profile_obis_canonical="1-0:98.1.0*255",
    )
    res = await fetch_meter_profile(
        base_url="https://zonos.utility.local",
        http_client=client,
        request=req,
    )
    assert res.is_err
    assert res.unwrap_err().code == "ZONOS_PROFILE_READ_INVALID_ACK"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_zonos_profile_client_executes_sync_hesdb_query_with_audit_payloads() -> None:
    http = _RecordingHttpClient(body_bytes=b'[{"success": true, "value": []}]')
    client = ZonosProfileClient(http_client=http)
    assert client.vendor_key == ZONOS_VENDOR_KEY
    res = await client.execute_query(
        base_url="https://zonos.utility.local",
        request=WireQueryRequest(
            target_id="ZONOS-MTR-01",
            resource_code="1-0:98.1.0*255",
            destination=ZONOS_DESTINATION_HESDB,
        ),
    )
    assert res.is_ok
    out = res.unwrap()
    assert out.response_kind is WireQueryResponseKind.SYNC_DATA
    assert out.records == ({"success": True, "value": []},)
    assert out.request_payload_json is not None
    assert out.request_payload_json["endpointUrl"] == (
        f"https://zonos.utility.local{ZONOS_HESDB_PROFILE_READ_PATH}"
    )
    assert out.response_payload_json == {"items": [{"success": True, "value": []}]}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_zonos_profile_client_executes_async_meter_query_returning_job_id() -> None:
    http = _RecordingHttpClient(
        status_code=202,
        body_bytes=b'{"status": "ACCEPTED", "hesJobId": "zonos-async-7"}',
    )
    client = ZonosProfileClient(http_client=http)
    res = await client.execute_query(
        base_url="https://zonos.utility.local",
        request=WireQueryRequest(
            target_id="ZONOS-MTR-02",
            resource_code="1-0:94.91.0*255",
            destination=ZONOS_DESTINATION_METER,
        ),
    )
    assert res.is_ok
    out = res.unwrap()
    assert out.response_kind is WireQueryResponseKind.ASYNC_ACCEPTED
    assert out.async_job_id == "zonos-async-7"
    assert out.records == ()
    assert out.request_payload_json is not None
    assert out.request_payload_json["endpointUrl"] == (
        f"https://zonos.utility.local{ZONOS_METER_PROFILE_READ_PATH}"
    )
    assert out.response_payload_json == {"status": "ACCEPTED", "hesJobId": "zonos-async-7"}

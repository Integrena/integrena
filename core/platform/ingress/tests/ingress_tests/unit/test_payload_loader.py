"""Unit tests for core/platform/ingress Claim-Check payload hydration (zero mocks)."""

from __future__ import annotations

from typing import cast

import pytest

from audit import RawEventAuditRepositoryPort
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
)
from ingress import (
    InboundClaimCheckInput,
    InboundTransport,
    IngressErrorCode,
    hydrate_inbound_message,
)
from storage.ports import ObjectStoragePort

from ._fakes import (
    T0_UTC,
    InMemoryConnectionRepo,
    InMemoryObjectStorage,
    InMemoryRawEventRepo,
    StubRawEvent,
)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_hydrate_reads_inline_payload_resolving_connection_vendor() -> None:
    conn = ConnectionSpec.create(
        slug="vendor-a-rest",
        name="Vendor A",
        category="GENERIC",
        vendor="vendor_a",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://vendor-a.example.com",
        auth_type=ConnectionAuthType.NONE,
    ).unwrap()
    raw_repo = InMemoryRawEventRepo(
        {
            "ig_raw_1": StubRawEvent(
                id="ig_raw_1",
                source_system="fallback_src",
                bronze_uri=None,
                request_payload_json={"jobId": "J-1", "status": "OK"},
            )
        }
    )
    res = await hydrate_inbound_message(
        InboundClaimCheckInput(
            handler_key="demo.inbound",
            raw_event_id="ig_raw_1",
            trace_id="ig_trc_1",
            connection_id=conn.id,
            transport="webhook",
        ),
        event_type="demo.response",
        raw_event_repo=cast(RawEventAuditRepositoryPort, raw_repo),
        object_storage=None,
        connection_repo=cast(ConnectionRepositoryPort, InMemoryConnectionRepo((conn,))),
        clock=lambda: T0_UTC,
    )
    assert res.is_ok
    msg = res.unwrap()
    assert msg.transport is InboundTransport.WEBHOOK
    assert msg.source_system == "vendor_a"
    assert msg.payload == {"jobId": "J-1", "status": "OK"}
    assert msg.raw_event_id == "ig_raw_1"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_hydrate_spills_from_bronze_rejects_malformed_json() -> None:
    storage = InMemoryObjectStorage(
        {
            "s3://bronze/ok.json": b'{"jobId":"J-2"}',
            "s3://bronze/bad.json": b"{invalid-json",
            "s3://bronze/list.json": b"[1,2,3]",
        }
    )
    ok_res = await hydrate_inbound_message(
        InboundClaimCheckInput(
            handler_key="demo.inbound",
            raw_event_id="ig_raw_ok",
            trace_id="ig_trc_2",
            bronze_uri="s3://bronze/ok.json",
            source_system="VendorB",
            transport="API",
        ),
        event_type="demo.response",
        raw_event_repo=None,
        object_storage=cast(ObjectStoragePort, storage),
        connection_repo=None,
        clock=lambda: T0_UTC,
    )
    assert ok_res.is_ok
    assert ok_res.unwrap().source_system == "vendorb"
    assert ok_res.unwrap().transport is InboundTransport.API
    assert ok_res.unwrap().payload == {"jobId": "J-2"}

    bad_res = await hydrate_inbound_message(
        InboundClaimCheckInput(
            handler_key="demo.inbound",
            raw_event_id="ig_raw_bad",
            trace_id="ig_trc_3",
            bronze_uri="s3://bronze/bad.json",
        ),
        event_type="demo.response",
        raw_event_repo=None,
        object_storage=cast(ObjectStoragePort, storage),
        connection_repo=None,
    )
    assert bad_res.is_err
    assert bad_res.unwrap_err().code == IngressErrorCode.INVALID_PAYLOAD.value

    list_res = await hydrate_inbound_message(
        InboundClaimCheckInput(
            handler_key="demo.inbound",
            raw_event_id="ig_raw_list",
            trace_id="ig_trc_4",
            bronze_uri="s3://bronze/list.json",
        ),
        event_type="demo.response",
        raw_event_repo=None,
        object_storage=cast(ObjectStoragePort, storage),
        connection_repo=None,
    )
    assert list_res.is_err
    assert list_res.unwrap_err().code == IngressErrorCode.INVALID_PAYLOAD.value

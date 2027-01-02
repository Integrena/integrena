"""SRP unit tests for KafkaHesDeviceCommandAdapter and ConnectionRoutedHesCommandAdapter."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from connections import ConnectionProtocol
from connectors.runtime.command_router import ConnectionRoutedCommandTransport
from connectors.runtime.command_transport import (
    KafkaCommandTransport,
    RestCommandTransport,
)
from energy.domain.models import (
    DeviceCommandType,
    EnergyConnectionCategory,
    HesDispatchMode,
)
from energy.use_cases.remote_disconnection.activities import (
    cancel_hes_device_command,
    dispatch_hes_device_command,
)
from http_client import HttpResponseSnapshot
from seedwork import NotFoundError, Result

from ._fakes import (
    FakeConnectionRepo,
    FakeHttpClient,
    FakeKafkaPublisher,
    StubDeliveryExecutor,
    make_cmd,
    make_conn,
)


@pytest.mark.unit
async def test_kafka_hes_adapter_publishes_dispatch() -> None:
    conn = make_conn(
        conn_id="ig_con_hes_kafka",
        slug="siemens-kafka-hes",
        category=EnergyConnectionCategory.HES,
        protocol=ConnectionProtocol.KAFKA,
        vendor="siemens",
        endpoint_url="kafka.internal:9092",
        public_config_json={"command_topic": "energy.hes.siemens.commands"},
    )
    pub = FakeKafkaPublisher()
    executor = StubDeliveryExecutor()
    transport = ConnectionRoutedCommandTransport(
        connection_repo=FakeConnectionRepo((conn,)),
        rest_transport=RestCommandTransport(
            http_client=FakeHttpClient([]), delivery_executor=executor
        ),
        kafka_transport=KafkaCommandTransport(publisher=pub, delivery_executor=executor),
        connection_category=EnergyConnectionCategory.HES.value,
    )
    cmd = make_cmd("ig_cmb_5")

    res = await dispatch_hes_device_command(
        transport,
        batch_id="ig_cmb_5",
        command=cmd,
        hes_vendor="siemens",
        hes_device_id="DEV-500",
        hes_connection_id=conn.id,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-5",
        expires_at_utc=cmd.expires_at_utc,
    )
    assert res.is_ok
    out = res.unwrap()
    assert out.hes_transport is ConnectionProtocol.KAFKA
    assert out.dispatch_mode is HesDispatchMode.ASYNC_ACCEPTED
    assert len(pub.published) == 1
    assert pub.published[0][0] == "energy.hes.siemens.commands"


@pytest.mark.unit
async def test_kafka_hes_adapter_publishes_cancel() -> None:
    conn = make_conn(
        conn_id="ig_con_hes_kafka_cancel",
        slug="siemens-kafka-hes",
        category=EnergyConnectionCategory.HES,
        protocol=ConnectionProtocol.KAFKA,
        vendor="siemens",
        endpoint_url="kafka.internal:9092",
        public_config_json={"command_topic": "energy.hes.siemens.commands"},
    )
    pub = FakeKafkaPublisher()
    executor = StubDeliveryExecutor()
    transport = ConnectionRoutedCommandTransport(
        connection_repo=FakeConnectionRepo((conn,)),
        rest_transport=RestCommandTransport(
            http_client=FakeHttpClient([]), delivery_executor=executor
        ),
        kafka_transport=KafkaCommandTransport(publisher=pub, delivery_executor=executor),
        connection_category=EnergyConnectionCategory.HES.value,
    )
    cmd = (
        make_cmd("ig_cmb_5c")
        .mark_dispatched_async(
            hes_vendor="siemens",
            hes_connection_id=conn.id,
            hes_transport=ConnectionProtocol.KAFKA,
            hes_device_id="DEV-500C",
            hes_command_id="hes-k-5c",
            hes_delivery_ledger_id="ig_dlv_5c",
            dispatched_at_utc=datetime(2026, 6, 15, 10, 5, tzinfo=UTC),
        )
        .unwrap()
    )

    cancel_res = await cancel_hes_device_command(
        transport,
        batch_id="ig_cmb_5c",
        command=cmd,
        reason="Operator cancelled",
        correlation_id="cor-5c",
    )
    assert cancel_res.is_ok
    assert cancel_res.unwrap().cancelled is True
    assert len(pub.published) == 1


@pytest.mark.unit
async def test_kafka_hes_adapter_forwards_connection_on_dispatch_cancel() -> None:
    hes_conn = make_conn(
        conn_id="ig_conn_hes_ext",
        slug="itron-kafka-hes",
        category=EnergyConnectionCategory.HES,
        protocol=ConnectionProtocol.KAFKA,
        vendor="itron",
        endpoint_url="hes-kafka.utility.example:9093",
        public_config_json={"command_topic": "itron.hes.commands"},
    )
    pub = FakeKafkaPublisher()
    executor = StubDeliveryExecutor()
    transport = ConnectionRoutedCommandTransport(
        connection_repo=FakeConnectionRepo((hes_conn,)),
        rest_transport=RestCommandTransport(
            http_client=FakeHttpClient([]), delivery_executor=executor
        ),
        kafka_transport=KafkaCommandTransport(publisher=pub, delivery_executor=executor),
        connection_category=EnergyConnectionCategory.HES.value,
    )
    cmd = make_cmd("ig_cmdb_1", "M-100")
    disp_res = await dispatch_hes_device_command(
        transport,
        batch_id="ig_cmdb_1",
        command=cmd,
        hes_vendor="itron",
        hes_device_id="DEV-1",
        hes_connection_id=hes_conn.id,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-ext-1",
        expires_at_utc=datetime(2026, 6, 15, 12, 0, tzinfo=UTC),
    )
    assert disp_res.is_ok
    dispatched = cmd.mark_dispatched_async(
        hes_vendor="itron",
        hes_connection_id=hes_conn.id,
        hes_transport=ConnectionProtocol.KAFKA,
        hes_device_id="DEV-1",
        hes_command_id="hes-k-1",
        hes_delivery_ledger_id="ig_dlv_1",
        dispatched_at_utc=datetime(2026, 6, 15, 10, 5, tzinfo=UTC),
    ).unwrap()
    cancel_res = await cancel_hes_device_command(
        transport,
        batch_id="ig_cmdb_1",
        command=dispatched,
        reason="expired",
        correlation_id="cor-ext-2",
    )
    assert cancel_res.is_ok
    assert pub.connections == [hes_conn, hes_conn]


@pytest.mark.unit
async def test_connection_routed_hes_adapter_dispatches_by_protocol() -> None:
    rest_conn = make_conn(
        conn_id="ig_con_rest",
        slug="lg-rest",
        category=EnergyConnectionCategory.HES,
        protocol=ConnectionProtocol.REST,
        vendor="landis_gyr",
        endpoint_url="https://hes.example.com",
    )
    kafka_conn = make_conn(
        conn_id="ig_con_kafka",
        slug="siemens-kafka",
        category=EnergyConnectionCategory.HES,
        protocol=ConnectionProtocol.KAFKA,
        vendor="siemens",
        endpoint_url="kafka.internal:9092",
        public_config_json={"command_topic": "energy.hes.siemens.commands"},
    )
    http = FakeHttpClient(
        [
            Result.ok(
                HttpResponseSnapshot(
                    status_code=202,
                    headers={},
                    body_bytes=b'{"ackId":"rest-ack-1"}',
                    url="https://hes.example.com/commands",
                    attempts=1,
                )
            )
        ]
    )
    pub = FakeKafkaPublisher()
    executor = StubDeliveryExecutor()
    routed = ConnectionRoutedCommandTransport(
        connection_repo=FakeConnectionRepo((rest_conn, kafka_conn)),
        rest_transport=RestCommandTransport(http_client=http, delivery_executor=executor),
        kafka_transport=KafkaCommandTransport(publisher=pub, delivery_executor=executor),
        connection_category=EnergyConnectionCategory.HES.value,
    )

    cmd_rest = make_cmd("ig_cmb_6", "M-REST")
    r1 = await dispatch_hes_device_command(
        routed,
        batch_id="ig_cmb_6",
        command=cmd_rest,
        hes_vendor="landis_gyr",
        hes_device_id="DEV-R",
        hes_connection_id=rest_conn.id,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-6",
        expires_at_utc=cmd_rest.expires_at_utc,
    )
    assert r1.is_ok and r1.unwrap().hes_transport is ConnectionProtocol.REST

    cmd_kafka = make_cmd("ig_cmb_6", "M-KAFKA")
    r2 = await dispatch_hes_device_command(
        routed,
        batch_id="ig_cmb_6",
        command=cmd_kafka,
        hes_vendor="siemens",
        hes_device_id="DEV-K",
        hes_connection_id=kafka_conn.id,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-6",
        expires_at_utc=cmd_kafka.expires_at_utc,
    )
    assert r2.is_ok and r2.unwrap().hes_transport is ConnectionProtocol.KAFKA

    r_missing = await dispatch_hes_device_command(
        routed,
        batch_id="ig_cmb_6",
        command=cmd_kafka,
        hes_vendor="unknown_vendor",
        hes_device_id="DEV-U",
        hes_connection_id=None,
        command_type=DeviceCommandType.REMOTE_DISCONNECT,
        correlation_id="cor-6",
        expires_at_utc=cmd_kafka.expires_at_utc,
    )
    assert r_missing.is_err and isinstance(r_missing.unwrap_err(), NotFoundError)

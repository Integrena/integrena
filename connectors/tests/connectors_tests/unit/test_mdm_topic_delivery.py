"""Unit tests for Root-2 connectors.runtime.mdm_delivery Kafka topic publishing helpers."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    ConnectionStatus,
)
from connectors.runtime.mdm_delivery import (
    DEFAULT_MDM_TARGET_SYSTEM,
    MdmTopicMessage,
    publish_mdm_topic_messages,
    resolve_mdm_kafka_target,
)
from delivery_ledger import DeliveryReceipt, DeliveryTransport
from seedwork import DomainError, JsonValue, Result, TransientError

_T0 = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)


class _FakeMdmKafkaTarget:
    def __init__(
        self,
        *,
        conn: ConnectionSpec | None = None,
        fail_on_call: int | None = None,
    ) -> None:
        self._conn = conn
        self._fail_on_call = fail_on_call
        self.published: list[tuple[str, str, str, str]] = []

    async def find_connection(
        self,
        *,
        categories: str | tuple[str, ...],
        protocol: ConnectionProtocol,
        vendor: str | None = None,
        slug: str | None = None,
        target_label: str = "connection",
    ) -> Result[ConnectionSpec | None, DomainError]:
        _ = (categories, protocol, vendor, slug, target_label)
        return Result.ok(self._conn)

    async def publish_kafka_idempotent(
        self,
        *,
        topic: str,
        key: str,
        event_type: str,
        idempotency_key: str,
        target_system: str,
        record_count: int,
        payload_bytes: bytes,
        entity_type: str | None = None,
        entity_id: str | None = None,
        contains_pii: bool = True,
        connection: ConnectionSpec | None = None,
        audit_payload_json: JsonValue | None = None,
        correlation_id: str | None = None,
    ) -> Result[DeliveryReceipt, DomainError]:
        _ = (
            event_type,
            record_count,
            payload_bytes,
            entity_type,
            entity_id,
            contains_pii,
            connection,
            audit_payload_json,
            correlation_id,
        )
        call_num = len(self.published) + 1
        if self._fail_on_call == call_num:
            return Result.fail(TransientError(code="KAFKA_DOWN", message="Broker unavailable"))
        self.published.append((topic, key, idempotency_key, target_system))
        return Result.ok(
            DeliveryReceipt(
                delivery_ledger_id=f"ig_dlv_{call_num}",
                idempotency_key=idempotency_key,
                target_system=target_system,
                transport=DeliveryTransport.KAFKA,
                external_ack_id=f"ack-{call_num}",
                http_status_code=None,
                was_idempotent_replay=False,
                delivered_at_utc=_T0,
            )
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_mdm_kafka_target_normalizes_connection_vendor() -> None:
    conn = ConnectionSpec(
        id="ig_con_mdm_1",
        slug="oracle-mdm-kafka",
        name="Oracle MDM Kafka",
        category="MDM",
        vendor="  Oracle_MDMS ",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="kafka://broker:9092",
        auth_type=ConnectionAuthType.NONE,
        status=ConnectionStatus.ACTIVE,
    )
    target = _FakeMdmKafkaTarget(conn=conn)
    resolved_conn, target_system = await resolve_mdm_kafka_target(
        target,
        categories=("MDM", "MESSAGING"),
    )
    assert resolved_conn == conn
    assert target_system == "oracle_mdms"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resolve_mdm_kafka_target_falls_back_to_default_system() -> None:
    target = _FakeMdmKafkaTarget(conn=None)
    resolved_conn, target_system = await resolve_mdm_kafka_target(
        target,
        categories=("MDM", "MESSAGING"),
    )
    assert resolved_conn is None
    assert target_system == DEFAULT_MDM_TARGET_SYSTEM


@pytest.mark.unit
@pytest.mark.asyncio
async def test_publish_mdm_topic_messages_returns_ordered_receipts() -> None:
    target = _FakeMdmKafkaTarget()
    messages = (
        MdmTopicMessage(
            topic="mdm.readings",
            key="M-1",
            event_type="mdm.reading",
            idempotency_key="idem-1",
            entity_type="PROFILE_COMMAND",
            entity_id="cmd-1",
            record_count=1,
            payload_bytes=b'{"id":1}',
        ),
        MdmTopicMessage(
            topic="mdm.status",
            key="M-1",
            event_type="mdm.status",
            idempotency_key="idem-2",
            entity_type="PROFILE_COMMAND",
            entity_id="cmd-1",
            record_count=1,
            payload_bytes=b'{"status":"OK"}',
        ),
    )

    res = await publish_mdm_topic_messages(
        target,
        connection=None,
        target_system="oracle_mdms",
        messages=messages,
    )

    assert res.is_ok
    receipts = res.unwrap()
    assert len(receipts) == 2
    assert [r.idempotency_key for r in receipts] == ["idem-1", "idem-2"]
    assert target.published == [
        ("mdm.readings", "M-1", "idem-1", "oracle_mdms"),
        ("mdm.status", "M-1", "idem-2", "oracle_mdms"),
    ]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_publish_mdm_topic_messages_stops_on_first_publish_error() -> None:
    target = _FakeMdmKafkaTarget(fail_on_call=2)
    messages = (
        MdmTopicMessage(
            topic="mdm.readings",
            key="M-1",
            event_type="mdm.reading",
            idempotency_key="idem-1",
            entity_type="PROFILE_COMMAND",
            entity_id="cmd-1",
            record_count=1,
            payload_bytes=b"{}",
        ),
        MdmTopicMessage(
            topic="mdm.status",
            key="M-1",
            event_type="mdm.status",
            idempotency_key="idem-2",
            entity_type="PROFILE_COMMAND",
            entity_id="cmd-1",
            record_count=1,
            payload_bytes=b"{}",
        ),
    )

    res = await publish_mdm_topic_messages(
        target,
        connection=None,
        target_system="oracle_mdms",
        messages=messages,
    )

    assert res.is_err
    assert res.unwrap_err().code == "KAFKA_DOWN"
    assert len(target.published) == 1

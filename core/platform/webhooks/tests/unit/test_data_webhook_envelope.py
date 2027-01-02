"""Unit tests for DataWebhookEnvelope raw-byte codec and multi-tenant partition keys."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime

import pytest

from webhooks import (
    DataWebhookEnvelope,
    extract_webhook_partition_key,
)

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


@pytest.mark.unit
def test_data_webhook_envelope_preserves_exact_raw_bytes_roundtrip() -> None:
    raw_body = b'{\n  "external_id" : "CUST-001",\n  "note": "untouched  spacing"\n}'
    sha = hashlib.sha256(raw_body).hexdigest()
    env = DataWebhookEnvelope.from_raw_bytes(
        trace_id="ig_trc_01",
        correlation_id="corr-1",
        endpoint_slug="erp-prod",
        event_name="record.updated",
        connection_id="ig_con_1",
        entity_id="ig_ent_1",
        canonical_entity_type="SAMPLE_RECORD",
        external_dedup_key="dedup-1",
        payload_sha256=sha,
        raw_body=raw_body,
        bronze_uri=None,
        payload_bytes=len(raw_body),
        received_at_utc=_NOW,
        headers=(("x-event-type", "record.updated"),),
        records_count=1,
        partition_key="tenant-a:ig_con_1:ig_ent_1:CUST-001",
        tenant_id="tenant-a",
        app_slug="billing",
    )
    wire = env.to_wire_bytes()
    decoded = DataWebhookEnvelope.from_wire_bytes(wire).unwrap()
    assert decoded == env
    recovered = decoded.decode_inline_raw_bytes().unwrap()
    assert recovered == raw_body
    assert hashlib.sha256(recovered or b"").hexdigest() == sha


@pytest.mark.unit
def test_data_webhook_envelope_enforces_exactly_one_payload_source() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        DataWebhookEnvelope.from_raw_bytes(
            trace_id="ig_trc_01",
            correlation_id=None,
            endpoint_slug="erp",
            event_name=None,
            connection_id="ig_con_1",
            entity_id="ig_ent_1",
            canonical_entity_type="SAMPLE_RECORD",
            external_dedup_key=None,
            payload_sha256="a" * 64,
            raw_body=b"{}",
            bronze_uri="s3://bronze/x.json",
            payload_bytes=2,
            received_at_utc=_NOW,
        )

    with pytest.raises(ValueError, match="exactly one"):
        DataWebhookEnvelope.from_raw_bytes(
            trace_id="ig_trc_01",
            correlation_id=None,
            endpoint_slug="erp",
            event_name=None,
            connection_id="ig_con_1",
            entity_id="ig_ent_1",
            canonical_entity_type="SAMPLE_RECORD",
            external_dedup_key=None,
            payload_sha256="a" * 64,
            raw_body=None,
            bronze_uri=None,
            payload_bytes=0,
            received_at_utc=_NOW,
        )


@pytest.mark.unit
def test_data_webhook_envelope_rejects_corrupt_wire_frames() -> None:
    assert DataWebhookEnvelope.from_wire_bytes(b"{not-json").unwrap_err().code == (
        "CORRUPT_DATA_WEBHOOK_ENVELOPE"
    )
    assert DataWebhookEnvelope.from_wire_bytes(b"[]").unwrap_err().code == (
        "CORRUPT_DATA_WEBHOOK_ENVELOPE"
    )
    env = DataWebhookEnvelope(
        trace_id="ig_trc_1",
        correlation_id=None,
        endpoint_slug="erp",
        event_name=None,
        connection_id="ig_con_1",
        entity_id="ig_ent_1",
        canonical_entity_type="SAMPLE",
        external_dedup_key=None,
        payload_sha256="a" * 64,
        payload_bytes=2,
        received_at_utc=_NOW,
        raw_body_b64="!!!invalid-base64!!!",
    )
    assert env.decode_inline_raw_bytes().unwrap_err().code == "CORRUPT_DATA_WEBHOOK_ENVELOPE"


@pytest.mark.unit
def test_extract_webhook_partition_key_scopes_multi_tenant_records() -> None:
    single = extract_webhook_partition_key(
        connection_id="ig_con_1",
        entity_id="ig_ent_1",
        records=({"external_id": "ACC-42"},),
    )
    assert single == "ig_con_1:ig_ent_1:ACC-42"

    mt = extract_webhook_partition_key(
        connection_id="ig_con_1",
        entity_id="ig_ent_1",
        records=({"external_id": "ACC-42"},),
        tenant_id="tenant-west",
    )
    assert mt == "tenant-west:ig_con_1:ig_ent_1:ACC-42"

    batch = extract_webhook_partition_key(
        connection_id="ig_con_1",
        entity_id="ig_ent_1",
        records=({"external_id": "A"}, {"external_id": "B"}),
        tenant_id="tenant-west",
    )
    assert batch == "tenant-west:ig_con_1:ig_ent_1"

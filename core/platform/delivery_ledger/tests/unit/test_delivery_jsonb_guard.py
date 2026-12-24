"""SRP unit tests verifying fast-fail inline JSONB caps on DeliveryLedger writes."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime

import pytest

from database import INLINE_JSONB_PAYLOAD_TOO_LARGE_CODE, MAX_INLINE_JSONB_BYTES
from delivery_ledger.adapters import validate_delivery_claim_input, validate_delivery_final_input
from delivery_ledger.domain import DeliveryLedgerEntry, DeliveryTransport


@pytest.mark.unit
def test_delivery_ledger_validators_reject_oversized_inline_jsonb() -> None:
    now = datetime(2026, 12, 24, 12, 0, tzinfo=UTC)
    oversized_claim = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-oversized-1",
        target_system="target_erp",
        transport=DeliveryTransport.REST,
        payload_sha256=hashlib.sha256(b"oversized-claim").hexdigest(),
        record_count=1,
        request_payload_json={"blob": "x" * MAX_INLINE_JSONB_BYTES},
        created_at_utc=now,
    ).unwrap()
    claim_res = validate_delivery_claim_input(oversized_claim, now_utc=now)
    assert claim_res.is_err
    assert claim_res.unwrap_err().code == INLINE_JSONB_PAYLOAD_TOO_LARGE_CODE

    valid_claim = DeliveryLedgerEntry.in_flight(
        idempotency_key="idem-oversized-2",
        target_system="target_erp",
        transport=DeliveryTransport.REST,
        payload_sha256=hashlib.sha256(b"small-claim").hexdigest(),
        record_count=1,
        request_payload_json={"ok": True},
        created_at_utc=now,
    ).unwrap()
    oversized_final = valid_claim.mark_delivered(
        http_status_code=200,
        response_payload_json={"blob": "y" * MAX_INLINE_JSONB_BYTES},
        delivered_at_utc=now,
    ).unwrap()
    final_err = validate_delivery_final_input(oversized_final)
    assert final_err is not None
    assert final_err.code == INLINE_JSONB_PAYLOAD_TOO_LARGE_CODE

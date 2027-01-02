"""Property-based Hypothesis tests for Layer-1 cryptographic, SSRF, and scrubbing primitives."""

from __future__ import annotations

import ipaddress
from datetime import UTC, datetime, timedelta

import pytest
from hypothesis import assume, given
from hypothesis import strategies as st

from security import (
    AesGcmTokenCipher,
    HmacSha256Signer,
    HmacSha256Verifier,
    SsrfPolicy,
    evaluate_ip_ssrf_policy,
    scrub_string_value,
)

_NON_EMPTY_ASCII = st.text(
    alphabet=st.characters(min_codepoint=33, max_codepoint=126),
    min_size=8,
    max_size=64,
)
_SAFE_SECRET_TOKEN = st.text(
    alphabet="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-",
    min_size=12,
    max_size=48,
)


@pytest.mark.unit
@given(
    secret=st.binary(min_size=16, max_size=64),
    payload=st.binary(min_size=0, max_size=4096),
    skew_seconds=st.integers(min_value=-240, max_value=30),
)
def test_hmac_sha256_roundtrip_accepts_valid_signatures(
    secret: bytes,
    payload: bytes,
    skew_seconds: int,
) -> None:
    now = datetime(2026, 6, 15, 12, 0, 0, tzinfo=UTC)
    ts_unix = int((now + timedelta(seconds=skew_seconds)).timestamp())
    sig = HmacSha256Signer().sign(secret=secret, payload=payload, timestamp_unix=ts_unix).unwrap()
    verified = HmacSha256Verifier(max_past_seconds=300, max_future_seconds=60).verify(
        secret=secret,
        payload=payload,
        timestamp_unix=ts_unix,
        provided_signature=sig,
        now_utc=now,
    )
    assert verified.is_ok


@pytest.mark.unit
@given(
    secret=st.binary(min_size=16, max_size=64),
    payload=st.binary(min_size=1, max_size=2048),
    flip_index=st.integers(min_value=0, max_value=2047),
)
def test_hmac_sha256_rejects_any_single_byte_payload_tamper(
    secret: bytes,
    payload: bytes,
    flip_index: int,
) -> None:
    now = datetime(2026, 6, 15, 12, 0, 0, tzinfo=UTC)
    ts_unix = int(now.timestamp())
    sig = HmacSha256Signer().sign(secret=secret, payload=payload, timestamp_unix=ts_unix).unwrap()
    idx = flip_index % len(payload)
    tampered = bytearray(payload)
    tampered[idx] ^= 0x01
    verified = HmacSha256Verifier(max_past_seconds=300, max_future_seconds=60).verify(
        secret=secret,
        payload=bytes(tampered),
        timestamp_unix=ts_unix,
        provided_signature=sig,
        now_utc=now,
    )
    assert verified.is_err


@pytest.mark.unit
@given(
    key=st.binary(min_size=32, max_size=32),
    plaintext=st.text(min_size=0, max_size=512),
)
def test_aes_gcm_cipher_roundtrip_preserves_arbitrary_plaintext(
    key: bytes,
    plaintext: str,
) -> None:
    cipher = AesGcmTokenCipher(key)
    ciphertext = cipher.encrypt(plaintext)
    assert ciphertext.startswith("v1:")
    if len(plaintext) >= 12:
        assert plaintext not in ciphertext
    assert cipher.decrypt(ciphertext).unwrap() == plaintext


@pytest.mark.unit
@given(
    key_a=st.binary(min_size=32, max_size=32),
    key_b=st.binary(min_size=32, max_size=32),
    plaintext=_NON_EMPTY_ASCII,
)
def test_aes_gcm_cipher_rejects_mismatched_key(
    key_a: bytes,
    key_b: bytes,
    plaintext: str,
) -> None:
    if key_a == key_b:
        return
    ciphertext = AesGcmTokenCipher(key_a).encrypt(plaintext)
    assert AesGcmTokenCipher(key_b).decrypt(ciphertext).is_err


@pytest.mark.unit
@given(
    token=_SAFE_SECRET_TOKEN,
    prefix=st.text(alphabet="abcdefghijklmnopqrstuvwxyz :/", min_size=0, max_size=24),
)
def test_scrub_string_value_strips_embedded_bearer_credentials(
    token: str,
    prefix: str,
) -> None:
    assume(token not in prefix)
    raw = f"{prefix} Authorization: Bearer {token} end"
    scrubbed = scrub_string_value(raw)
    assert "Bearer [REDACTED]" in scrubbed
    assert token not in scrubbed


@pytest.mark.unit
@given(
    octet_b=st.integers(min_value=0, max_value=255),
    octet_c=st.integers(min_value=0, max_value=255),
    octet_d=st.integers(min_value=0, max_value=255),
)
def test_strict_ssrf_policy_blocks_all_private_loopback_ips(
    octet_b: int,
    octet_c: int,
    octet_d: int,
) -> None:
    strict = SsrfPolicy()
    for candidate in (
        f"10.{octet_b}.{octet_c}.{octet_d}",
        f"127.{octet_b}.{octet_c}.{octet_d}",
        f"169.254.{octet_c}.{octet_d}",
    ):
        assert evaluate_ip_ssrf_policy(ipaddress.ip_address(candidate), strict) is not None

"""Zero-mock unit tests for SmtpEmailChannelStrategy delivery & error classification."""

from __future__ import annotations

import ipaddress
import smtplib
import ssl
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from notification import (
    ChannelDeliveryContext,
    NotificationChannel,
    NotificationRoute,
    NotificationSeverity,
    SmtpEmailChannelStrategy,
)
from notification.adapters.channels import _send_smtp_sync
from security import IpAddress, SsrfPolicy
from seedwork import DomainError, Result, ValidationError

from ._notification_fakes import make_delivery, make_record


class _StaticResolver:
    def __init__(self, ips: tuple[IpAddress, ...]) -> None:
        self._ips = ips

    async def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        _ = hostname
        return self._ips


class _MemorySecrets:
    def __init__(self, values: dict[str, str]) -> None:
        self._values = values

    def get_secret(self, key: str) -> Result[str, DomainError]:
        val = self._values.get(key)
        if val is None:
            return Result.fail(ValidationError(code="SECRET_MISSING", message="missing"))
        return Result.ok(val)


@dataclass(frozen=True)
class _SentEmail:
    pinned_ips: tuple[str, ...]
    smtp_host: str
    smtp_port: int
    use_tls: bool
    implicit_tls: bool
    username: str | None
    password: str | None
    from_address: str
    to_addresses: tuple[str, ...]
    subject: str
    body: str


class _RecordingSmtpSender:
    def __init__(self, error_to_raise: Exception | None = None) -> None:
        self._error = error_to_raise
        self.sent: list[_SentEmail] = []

    def __call__(
        self,
        *,
        pinned_ips: tuple[str, ...],
        smtp_host: str,
        smtp_port: int,
        use_tls: bool,
        implicit_tls: bool,
        username: str | None,
        password: str | None,
        from_address: str,
        to_addresses: list[str],
        subject: str,
        body: str,
    ) -> None:
        if self._error is not None:
            raise self._error
        self.sent.append(
            _SentEmail(
                pinned_ips=pinned_ips,
                smtp_host=smtp_host,
                smtp_port=smtp_port,
                use_tls=use_tls,
                implicit_tls=implicit_tls,
                username=username,
                password=password,
                from_address=from_address,
                to_addresses=tuple(to_addresses),
                subject=subject,
                body=body,
            )
        )


def _make_smtp_context(
    *,
    secret_ref: str | None = "smtp-pw",
    username: str | None = "alerts",
    subject: str = "Feeder Outage",
) -> ChannelDeliveryContext:
    route = NotificationRoute(
        id="rt_smtp",
        name="Ops Email",
        event_type="grid.outage.feeder",
        channel=NotificationChannel.EMAIL,
        min_severity=NotificationSeverity.INFO,
        target_audiences=("*",),
        secret_ref=secret_ref,
        channel_config={
            "smtp_host": "smtp.utility.example",
            "smtp_port": 587,
            "use_tls": True,
            "implicit_tls": False,
            "smtp_username": username,
            "from_address": "alerts@utility.example",
            "to_addresses": ["ops@utility.example"],
        },
        cooldown_seconds=0,
    )
    record = make_record(
        "ntf_smtp", title=subject, created_at=datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    )
    delivery = make_delivery(
        "del_smtp", notification_id=record.id, route_id=route.id, channel=NotificationChannel.EMAIL
    )
    return ChannelDeliveryContext(record=record, route=route, delivery=delivery)


def _strategy(sender: _RecordingSmtpSender) -> SmtpEmailChannelStrategy:
    return SmtpEmailChannelStrategy(
        secret_provider=_MemorySecrets({"smtp-pw": "s3cr3t"}),
        ssrf_policy=SsrfPolicy(allow_private_ips=False),
        resolver=_StaticResolver((ipaddress.ip_address("93.184.216.34"),)),
        smtp_sender=sender,
    )


@pytest.mark.unit
async def test_smtp_strategy_delivers_with_pinned_ip_credentials() -> None:
    sender = _RecordingSmtpSender()
    res = await _strategy(sender).deliver(_make_smtp_context())
    assert res.is_ok
    receipt = res.unwrap()
    assert receipt.http_status == 250
    assert receipt.external_message_id == "smtp:del_smtp"
    assert len(sender.sent) == 1
    assert sender.sent[0].pinned_ips == ("93.184.216.34",)
    assert sender.sent[0].username == "alerts"
    assert sender.sent[0].password == "s3cr3t"


@pytest.mark.unit
async def test_smtp_strategy_classifies_terminal_transient_errors() -> None:
    cases: tuple[tuple[Exception, str, bool], ...] = (
        (ValueError("header newline"), "EMAIL_INVALID_HEADER", True),
        (ssl.SSLCertVerificationError("hostname mismatch"), "SMTP_TLS_CERT_ERROR", True),
        (smtplib.SMTPAuthenticationError(535, b"bad auth"), "SMTP_AUTH_FAILED", True),
        (
            smtplib.SMTPRecipientsRefused({"ops@utility.example": (550, b"unknown")}),
            "SMTP_RECIPIENTS_REFUSED",
            True,
        ),
        (smtplib.SMTPResponseException(554, b"rejected"), "SMTP_PERMANENT_554", True),
        (smtplib.SMTPResponseException(421, b"busy"), "SMTP_TRANSIENT_421", False),
        (OSError("connection reset"), "SMTP_TRANSPORT_ERROR", False),
    )
    for exc, expected_code, expect_non_retryable in cases:
        res = await _strategy(_RecordingSmtpSender(exc)).deliver(_make_smtp_context())
        assert res.is_err
        err = res.unwrap_err()
        assert err.code == expected_code
        assert (not err.retryable) is expect_non_retryable


@pytest.mark.unit
def test_send_smtp_sync_raises_when_no_pinned_ips() -> None:
    with pytest.raises(OSError, match="Unable to connect"):
        _send_smtp_sync(
            pinned_ips=(),
            smtp_host="smtp.utility.example",
            smtp_port=587,
            use_tls=True,
            implicit_tls=False,
            username=None,
            password=None,
            from_address="alerts@utility.example",
            to_addresses=["ops@utility.example"],
            subject="Empty IPs",
            body="Body",
        )

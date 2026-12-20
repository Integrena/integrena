"""SRP unit tests for notification channel delivery strategies and transport error classification."""

from __future__ import annotations

import ipaddress
import ssl

import httpx
import pytest

from notification import (
    ChannelDeliveryContext,
    InAppChannelStrategy,
    NotificationChannel,
    NotificationRoute,
    NotificationSeverity,
    PagerDutyEventsV2Strategy,
    SignedWebhookChannelStrategy,
    SlackWebhookChannelStrategy,
    SmtpEmailChannelStrategy,
    TeamsWebhookChannelStrategy,
    build_default_channel_strategies,
)
from notification.adapters.channels import _format_safe_destination, _parse_bool_config
from security import IpAddress, SsrfPolicy
from security.http_ssrf import SsrfPinnedConnectionError
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError

from ._notification_fakes import make_delivery, make_record


class _Secrets:
    def __init__(self, data: dict[str, str]) -> None:
        self._data = data

    def get_secret(self, secret_ref: str) -> Result[str, DomainError]:
        val = self._data.get(secret_ref)
        if val is None:
            return Result.fail(NotFoundError(code="SECRET_NOT_FOUND", message=secret_ref))
        return Result.ok(val)


class _Resolver:
    def __init__(self, ip: str = "93.184.216.34") -> None:
        self._ips = (ipaddress.ip_address(ip),)

    async def resolve_ips(self, hostname: str) -> tuple[IpAddress, ...]:
        _ = hostname
        return self._ips


def _ctx(
    channel: NotificationChannel,
    *,
    route: NotificationRoute | None,
    event_type: str = "grid.outage.feeder",
    title: str = "Outage",
) -> ChannelDeliveryContext:
    rec = make_record("ntf_chan_1", event_type=event_type, title=title)
    delivery = make_delivery(
        "del_1",
        notification_id=rec.id,
        route_id=route.id if route else None,
        channel=channel,
    )
    return ChannelDeliveryContext(delivery=delivery, record=rec, route=route)


def _route(
    channel: NotificationChannel,
    *,
    endpoint_url: str | None = None,
    secret_ref: str | None = None,
    channel_config: JsonDict | None = None,
) -> NotificationRoute:
    return NotificationRoute(
        id="rt_1",
        name="Test Route",
        event_type="grid.outage.feeder",
        channel=channel,
        min_severity=NotificationSeverity.INFO,
        target_audiences=("*",),
        endpoint_url=endpoint_url,
        secret_ref=secret_ref,
        channel_config=channel_config or {},
    )


@pytest.mark.unit
async def test_inapp_strategy_default_registry_helpers() -> None:
    assert _format_safe_destination("https://[2001:db8::1]/path") == "https://[2001:db8::1]"
    assert _format_safe_destination("https://example.com:badport/a") == "https://example.com"
    assert _parse_bool_config(True, default=False) is True
    assert _parse_bool_config("yes", default=False) is True
    assert _parse_bool_config("no", default=True) is False
    assert _parse_bool_config("other", default=True) is True

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda req: httpx.Response(200))
    ) as client:
        strategies = build_default_channel_strategies(
            secret_provider=_Secrets({}),
            ssrf_policy=SsrfPolicy(),
            http_client=client,
        )
        assert set(strategies.keys()) == set(NotificationChannel)
        res = await InAppChannelStrategy().deliver(_ctx(NotificationChannel.IN_APP, route=None))
        assert res.unwrap().external_message_id == "ntf_chan_1"


@pytest.mark.unit
async def test_pagerduty_strategy_delivery_error_branches() -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        _ = request
        return httpx.Response(202, json={"status": "success"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        pd_route = _route(NotificationChannel.PAGERDUTY, secret_ref="pd")
        no_secret_strat = PagerDutyEventsV2Strategy(
            secret_provider=None, ssrf_policy=SsrfPolicy(), http_client=client, resolver=_Resolver()
        )
        assert (
            await no_secret_strat.deliver(_ctx(NotificationChannel.PAGERDUTY, route=pd_route))
        ).unwrap_err().code == "PAGERDUTY_ROUTING_KEY_REF_MISSING"

        missing_key_strat = PagerDutyEventsV2Strategy(
            secret_provider=_Secrets({}),
            ssrf_policy=SsrfPolicy(),
            http_client=client,
            resolver=_Resolver(),
        )
        assert (
            await missing_key_strat.deliver(_ctx(NotificationChannel.PAGERDUTY, route=pd_route))
        ).unwrap_err().code == "PAGERDUTY_ROUTING_KEY_NOT_FOUND"

        ok_strat = PagerDutyEventsV2Strategy(
            secret_provider=_Secrets({"pd": "routing-key-123"}),
            ssrf_policy=SsrfPolicy(),
            http_client=client,
            resolver=_Resolver(),
        )
        ok_res = await ok_strat.deliver(_ctx(NotificationChannel.PAGERDUTY, route=pd_route))
        assert ok_res.unwrap().http_status == 202


@pytest.mark.unit
async def test_webhook_slack_teams_transport_error_classification() -> None:
    wh_route = _route(
        NotificationChannel.WEBHOOK,
        endpoint_url="https://hooks.utility.example/notify",
        secret_ref="wh-sec",
    )
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda r: httpx.Response(200))
    ) as ok_client:
        strat_no_store = SignedWebhookChannelStrategy(
            secret_provider=None,
            ssrf_policy=SsrfPolicy(),
            http_client=ok_client,
            resolver=_Resolver(),
        )
        assert (
            await strat_no_store.deliver(_ctx(NotificationChannel.WEBHOOK, route=None))
        ).unwrap_err().code == "WEBHOOK_ROUTE_MISCONFIGURED"
        assert (
            await strat_no_store.deliver(_ctx(NotificationChannel.WEBHOOK, route=wh_route))
        ).unwrap_err().code == "SECRET_STORE_UNAVAILABLE"

        strat_missing = SignedWebhookChannelStrategy(
            secret_provider=_Secrets({}),
            ssrf_policy=SsrfPolicy(),
            http_client=ok_client,
            resolver=_Resolver(),
        )
        assert (
            await strat_missing.deliver(_ctx(NotificationChannel.WEBHOOK, route=wh_route))
        ).unwrap_err().code == "WEBHOOK_SECRET_MISSING"

        strat_ok = SignedWebhookChannelStrategy(
            secret_provider=_Secrets({"wh-sec": "s3cr3t"}),
            ssrf_policy=SsrfPolicy(),
            http_client=ok_client,
            resolver=_Resolver(),
        )
        assert (
            await strat_ok.deliver(
                _ctx(NotificationChannel.WEBHOOK, route=wh_route, event_type="bad\r\nevent")
            )
        ).unwrap_err().code == "WEBHOOK_INVALID_HEADERS"

        slack = SlackWebhookChannelStrategy(
            secret_provider=None, ssrf_policy=SsrfPolicy(), http_client=ok_client
        )
        assert (
            await slack.deliver(_ctx(NotificationChannel.SLACK, route=None))
        ).unwrap_err().code == "SLACK_SECRET_REF_MISSING"
        teams = TeamsWebhookChannelStrategy(
            secret_provider=_Secrets({}), ssrf_policy=SsrfPolicy(), http_client=ok_client
        )
        assert (
            await teams.deliver(_ctx(NotificationChannel.TEAMS, route=None))
        ).unwrap_err().code == "TEAMS_SECRET_REF_MISSING"
        assert (
            await teams.deliver(
                _ctx(
                    NotificationChannel.TEAMS,
                    route=_route(NotificationChannel.TEAMS, secret_ref="missing"),
                )
            )
        ).unwrap_err().code == "TEAMS_WEBHOOK_SECRET_NOT_FOUND"

    transport_cases: tuple[tuple[Exception, str], ...] = (
        (
            SsrfPinnedConnectionError(ValidationError(code="SSRF_BLOCKED", message="blocked")),
            "NOTIFICATION_SSRF_BLOCKED",
        ),
        (ssl.SSLCertVerificationError("bad cert"), "WEBHOOK_TLS_CERT_ERROR"),
        (ssl.SSLError("tls handshake"), "WEBHOOK_TLS_ERROR"),
        (httpx.LocalProtocolError("bad header"), "WEBHOOK_INVALID_REQUEST"),
        (httpx.ReadTimeout("timed out"), "WEBHOOK_TIMEOUT"),
        (httpx.ConnectError("reset"), "WEBHOOK_TRANSPORT_ERROR"),
    )
    for exc, expected_code in transport_cases:

        def _raise_exc(request: httpx.Request, err: Exception = exc) -> httpx.Response:
            _ = request
            raise err

        async with httpx.AsyncClient(transport=httpx.MockTransport(_raise_exc)) as err_client:
            strat = SignedWebhookChannelStrategy(
                secret_provider=_Secrets({"wh-sec": "s3cr3t"}),
                ssrf_policy=SsrfPolicy(),
                http_client=err_client,
                resolver=_Resolver(),
            )
            res = await strat.deliver(_ctx(NotificationChannel.WEBHOOK, route=wh_route))
            assert res.unwrap_err().code == expected_code


@pytest.mark.unit
async def test_smtp_email_strategy_config_header_secret_guards() -> None:
    strat = SmtpEmailChannelStrategy(
        secret_provider=None, ssrf_policy=SsrfPolicy(), resolver=_Resolver()
    )
    assert (
        await strat.deliver(_ctx(NotificationChannel.EMAIL, route=None))
    ).unwrap_err().code == "EMAIL_ROUTE_MISSING"
    assert (
        await strat.deliver(
            _ctx(
                NotificationChannel.EMAIL,
                route=_route(NotificationChannel.EMAIL, channel_config={}),
            )
        )
    ).unwrap_err().code == "EMAIL_SMTP_HOST_MISSING"
    assert (
        await strat.deliver(
            _ctx(
                NotificationChannel.EMAIL,
                route=_route(
                    NotificationChannel.EMAIL,
                    channel_config={"smtp_host": "smtp.example.com", "smtp_port": 0},
                ),
            )
        )
    ).unwrap_err().code == "EMAIL_INVALID_SMTP_PORT"
    assert (
        await strat.deliver(
            _ctx(
                NotificationChannel.EMAIL,
                route=_route(
                    NotificationChannel.EMAIL,
                    channel_config={"smtp_host": "smtp.example.com", "to_addresses": "bad"},
                ),
            )
        )
    ).unwrap_err().code == "EMAIL_RECIPIENTS_MISSING"
    assert (
        await strat.deliver(
            _ctx(
                NotificationChannel.EMAIL,
                route=_route(
                    NotificationChannel.EMAIL,
                    channel_config={"smtp_host": "smtp.example.com", "to_addresses": [" "]},
                ),
            )
        )
    ).unwrap_err().code == "EMAIL_RECIPIENTS_EMPTY"
    assert (
        await strat.deliver(
            _ctx(
                NotificationChannel.EMAIL,
                route=_route(
                    NotificationChannel.EMAIL,
                    channel_config={"smtp_host": "smtp.example.com", "to_addresses": ["a@b.com"]},
                ),
                title="Bad\r\nSubject",
            )
        )
    ).unwrap_err().code == "EMAIL_INVALID_HEADER"
    assert (
        await strat.deliver(
            _ctx(
                NotificationChannel.EMAIL,
                route=_route(
                    NotificationChannel.EMAIL,
                    secret_ref="smtp-pw",
                    channel_config={"smtp_host": "smtp.example.com", "to_addresses": ["a@b.com"]},
                ),
            )
        )
    ).unwrap_err().code == "SECRET_STORE_UNAVAILABLE"

    strat_missing_pw = SmtpEmailChannelStrategy(
        secret_provider=_Secrets({}), ssrf_policy=SsrfPolicy(), resolver=_Resolver()
    )
    assert (
        await strat_missing_pw.deliver(
            _ctx(
                NotificationChannel.EMAIL,
                route=_route(
                    NotificationChannel.EMAIL,
                    secret_ref="smtp-pw",
                    channel_config={"smtp_host": "smtp.example.com", "to_addresses": ["a@b.com"]},
                ),
            )
        )
    ).unwrap_err().code == "SMTP_PASSWORD_SECRET_MISSING"

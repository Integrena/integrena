"""Fail-closed SSRF and DNS validation for external broker bootstrap endpoints."""

from __future__ import annotations

import asyncio
import ipaddress
import re
from typing import TypeIs
from urllib.parse import urlparse

from security import (
    AsyncHostResolverPort,
    AsyncSystemDnsResolver,
    HostResolverPort,
    IpAddress,
    SsrfPolicy,
    evaluate_ip_ssrf_policy,
    is_ambiguous_numeric_hostname,
    normalize_hostname_ascii,
)
from seedwork import DomainError, Result, TransientError, ValidationError

_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")
_FORBIDDEN_BROKER_CHARS_RE = re.compile(r"[\s?#/@\\]")
_MAX_BOOTSTRAP_BROKERS = 10


def _is_async_resolver(
    resolver: AsyncHostResolverPort | HostResolverPort,
) -> TypeIs[AsyncHostResolverPort]:
    return asyncio.iscoroutinefunction(resolver.resolve_ips)


def _parse_broker_host_ports(endpoints: str) -> Result[tuple[tuple[str, int], ...], DomainError]:
    cleaned = endpoints.strip()
    if not cleaned or _CONTROL_CHAR_RE.search(cleaned):
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message="Broker endpoints must be non-empty ASCII host:port pairs without control chars.",
                remediation_hint="Provide comma-separated host:port bootstrap brokers.",
            )
        )
    raw_parts = cleaned.split(",")
    if any(not part.strip() for part in raw_parts):
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message="Broker endpoints must not contain empty comma-separated entries.",
                remediation_hint="Remove trailing or repeated commas from bootstrap_servers.",
            )
        )
    parts = [part.strip() for part in raw_parts]
    if len(parts) > _MAX_BOOTSTRAP_BROKERS:
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message=f"Broker endpoints must contain between 1 and {_MAX_BOOTSTRAP_BROKERS} brokers.",
                remediation_hint="Provide comma-separated host:port bootstrap brokers.",
            )
        )
    parsed_list: list[tuple[str, int]] = []
    for broker in parts:
        if "://" in broker:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Broker endpoint '{broker}' must not include a URL scheme.",
                    remediation_hint="Use bare host:port format (e.g. 'broker1.example.com:9093').",
                )
            )
        if _FORBIDDEN_BROKER_CHARS_RE.search(broker):
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=(
                        f"Broker endpoint '{broker}' contains forbidden whitespace, query, "
                        "fragment, credential, or path characters."
                    ),
                    remediation_hint="Use bare host:port format (e.g. 'broker1.example.com:9093').",
                )
            )
        try:
            parsed = urlparse(f"tcp://{broker}")
            port = parsed.port
        except ValueError as exc:
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Invalid broker endpoint '{broker}': {exc}",
                    remediation_hint="Specify valid host:port pairs with port 1..65535.",
                )
            )
        if (
            not parsed.hostname
            or port is None
            or port < 1
            or port > 65535
            or parsed.username is not None
            or parsed.password is not None
            or parsed.path
            or parsed.query
            or parsed.fragment
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_BROKER_CONFIG",
                    message=f"Invalid broker endpoint '{broker}'.",
                    remediation_hint="Specify valid host:port pairs without credentials or paths.",
                )
            )
        parsed_list.append((parsed.hostname, port))
    return Result.ok(tuple(parsed_list))


async def validate_broker_endpoints_ssrf(
    endpoints: str,
    *,
    policy: SsrfPolicy,
    resolver: AsyncHostResolverPort | HostResolverPort | None = None,
) -> Result[tuple[tuple[str, int], ...], DomainError]:
    """Validate every bootstrap broker host:port against SsrfPolicy (fail-closed)."""
    parsed_res = _parse_broker_host_ports(endpoints)
    if parsed_res.is_err:
        return Result.fail(parsed_res.unwrap_err())
    brokers = parsed_res.unwrap()

    normalized_allowlist: set[str] = set()
    if policy.allowed_hosts:
        for entry in policy.allowed_hosts:
            norm_entry = normalize_hostname_ascii(entry)
            if norm_entry.is_ok:
                normalized_allowlist.add(norm_entry.unwrap())

    validated: list[tuple[str, int]] = []
    for raw_host, port in brokers:
        host_res = normalize_hostname_ascii(raw_host)
        if host_res.is_err:
            return Result.fail(host_res.unwrap_err())
        hostname = host_res.unwrap()
        if policy.allowed_hosts and hostname not in normalized_allowlist:
            return Result.fail(
                ValidationError(
                    code="SSRF_BLOCKED",
                    message=f"Broker hostname '{hostname}' is not in the configured outbound allowlist.",
                    remediation_hint="Register the external broker hostname in the cell allowlist.",
                )
            )
        ips: tuple[IpAddress, ...]
        try:
            literal_ip = ipaddress.ip_address(hostname)
            ips = (literal_ip,)
        except ValueError:
            if is_ambiguous_numeric_hostname(hostname):
                return Result.fail(
                    ValidationError(
                        code="SSRF_BLOCKED",
                        message=(
                            f"Ambiguous non-standard numeric broker literal '{hostname}' is forbidden."
                        ),
                        remediation_hint="Use canonical IPv4, RFC 5952 IPv6, or a DNS hostname.",
                    )
                )
            try:
                if resolver is None:
                    async_resolver = AsyncSystemDnsResolver(
                        timeout_seconds=policy.dns_timeout_seconds
                    )
                    ips = await async_resolver.resolve_ips(hostname)
                elif _is_async_resolver(resolver):
                    ips = await asyncio.wait_for(
                        resolver.resolve_ips(hostname),
                        timeout=policy.dns_timeout_seconds,
                    )
                else:
                    ips = await asyncio.wait_for(
                        asyncio.to_thread(resolver.resolve_ips, hostname),
                        timeout=policy.dns_timeout_seconds,
                    )
            except (TimeoutError, OSError, ValueError) as exc:
                return Result.fail(
                    TransientError(
                        code="BROKER_DNS_RESOLUTION_FAILED",
                        message=f"Broker DNS resolution failed for '{hostname}': {exc}",
                        remediation_hint=(
                            "Verify private DNS / PrivateLink resolution for the external broker."
                        ),
                    )
                )
        if not ips:
            return Result.fail(
                TransientError(
                    code="BROKER_DNS_RESOLUTION_FAILED",
                    message=f"DNS returned zero IP addresses for broker '{hostname}'.",
                    remediation_hint="Verify DNS A/AAAA records for the external broker.",
                )
            )
        for ip in ips:
            violation = evaluate_ip_ssrf_policy(ip, policy)
            if violation is not None:
                return Result.fail(
                    ValidationError(
                        code="SSRF_BLOCKED",
                        message=(
                            f"External broker '{hostname}' resolved to restricted IP {ip} "
                            f"({violation.value})."
                        ),
                        remediation_hint="Verify external broker endpoints and cell SsrfPolicy.",
                    )
                )
        validated.append((hostname, port))
    return Result.ok(tuple(validated))

"""Pure unit tests for industry-agnostic connections.resolver functions."""

from __future__ import annotations

from datetime import UTC, datetime

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionResolutionErrorCode,
    ConnectionSpec,
    ConnectionStatus,
    find_active_connection,
    resolve_active_connection,
)


def _conn(
    *,
    slug: str,
    category: str = "MESSAGING",
    vendor: str = "kafka",
    protocol: ConnectionProtocol = ConnectionProtocol.KAFKA,
    status: ConnectionStatus = ConnectionStatus.ACTIVE,
) -> ConnectionSpec:
    now = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    return ConnectionSpec(
        id=f"ig_con_{slug}",
        slug=slug,
        name=slug,
        category=category,
        vendor=vendor,
        protocol=protocol,
        endpoint_url="broker.internal:9092",
        auth_type=ConnectionAuthType.NONE,
        status=status,
        created_at_utc=now,
        updated_at_utc=now,
    )


def test_resolve_by_exact_slug_among_multiple_active() -> None:
    conns = (
        _conn(slug="partner-primary", category="PARTNER", vendor="vendor_a"),
        _conn(slug="partner-secondary", category="PARTNER", vendor="vendor_b"),
    )
    res = resolve_active_connection(
        conns,
        categories="PARTNER",
        protocol=ConnectionProtocol.KAFKA,
        slug="partner-secondary",
    )
    assert res.is_ok
    assert res.unwrap().slug == "partner-secondary"


def test_resolve_supports_multiple_categories() -> None:
    conns = (_conn(slug="cell-broker", category="MESSAGING", vendor="redpanda"),)
    res = resolve_active_connection(
        conns,
        categories=("PARTNER", "MESSAGING"),
        protocol=ConnectionProtocol.KAFKA,
    )
    assert res.is_ok
    assert res.unwrap().slug == "cell-broker"


def test_resolve_fails_closed_on_inactive_slug() -> None:
    conns = (_conn(slug="partner-primary", category="PARTNER", status=ConnectionStatus.DISABLED),)
    res = resolve_active_connection(
        conns,
        categories="PARTNER",
        protocol=ConnectionProtocol.KAFKA,
        slug="partner-primary",
    )
    assert res.is_err
    assert res.unwrap_err().code == ConnectionResolutionErrorCode.CONNECTION_INACTIVE.value


def test_resolve_fails_closed_on_slug_mismatch_with_sole_active() -> None:
    conns = (_conn(slug="partner-a", category="PARTNER", vendor="vendor_a"),)
    res = resolve_active_connection(
        conns,
        categories="PARTNER",
        protocol=ConnectionProtocol.KAFKA,
        slug="partner-b",
    )
    assert res.is_err
    assert res.unwrap_err().code == ConnectionResolutionErrorCode.CONNECTION_MISMATCH.value


def test_resolve_fails_closed_on_ambiguous_active_connections() -> None:
    conns = (
        _conn(slug="partner-a", category="PARTNER"),
        _conn(slug="partner-b", category="PARTNER"),
    )
    res = resolve_active_connection(
        conns,
        categories="PARTNER",
        protocol=ConnectionProtocol.KAFKA,
    )
    assert res.is_err
    assert res.unwrap_err().code == ConnectionResolutionErrorCode.AMBIGUOUS_CONNECTION.value


def test_resolve_by_vendor_returns_matching_active_connection() -> None:
    conns = (
        _conn(
            slug="ext-vendor-a",
            category="EXTERNAL",
            vendor="vendor_a",
            protocol=ConnectionProtocol.REST,
        ),
        _conn(
            slug="ext-vendor-b",
            category="EXTERNAL",
            vendor="vendor_b",
            protocol=ConnectionProtocol.REST,
        ),
    )
    res = resolve_active_connection(
        conns,
        categories="EXTERNAL",
        protocol=ConnectionProtocol.REST,
        vendor="vendor_a",
    )
    assert res.is_ok
    assert res.unwrap().slug == "ext-vendor-a"


def test_resolve_by_vendor_returns_not_found_even_with_multiple_other_vendors() -> None:
    conns = (
        _conn(
            slug="ext-a-1",
            category="EXTERNAL",
            vendor="vendor_a",
            protocol=ConnectionProtocol.REST,
        ),
        _conn(
            slug="ext-a-2",
            category="EXTERNAL",
            vendor="vendor_a",
            protocol=ConnectionProtocol.REST,
        ),
    )
    res = resolve_active_connection(
        conns,
        categories="EXTERNAL",
        protocol=ConnectionProtocol.REST,
        vendor="vendor_missing",
    )
    assert res.is_err
    assert res.unwrap_err().code == ConnectionResolutionErrorCode.CONNECTION_NOT_FOUND.value


def test_resolve_by_vendor_rejects_mismatched_slug() -> None:
    conns = (
        _conn(
            slug="ext-vendor-a",
            category="EXTERNAL",
            vendor="vendor_a",
            protocol=ConnectionProtocol.REST,
        ),
    )
    res = resolve_active_connection(
        conns,
        categories="EXTERNAL",
        protocol=ConnectionProtocol.REST,
        vendor="vendor_a",
        slug="wrong-slug",
    )
    assert res.is_err
    assert res.unwrap_err().code == ConnectionResolutionErrorCode.CONNECTION_MISMATCH.value


def test_find_returns_none_when_absent() -> None:
    ok_res = find_active_connection(
        (),
        categories="PARTNER",
        protocol=ConnectionProtocol.KAFKA,
    )
    assert ok_res.is_ok
    assert ok_res.unwrap() is None


def test_resolve_returns_not_found_when_absent() -> None:
    err_res = resolve_active_connection(
        (),
        categories="PARTNER",
        protocol=ConnectionProtocol.KAFKA,
    )
    assert err_res.is_err
    assert err_res.unwrap_err().code == ConnectionResolutionErrorCode.CONNECTION_NOT_FOUND.value

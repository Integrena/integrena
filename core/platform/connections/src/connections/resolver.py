"""Industry-agnostic active ConnectionSpec lookup and fail-closed disambiguation."""

from __future__ import annotations

from collections.abc import Sequence
from enum import StrEnum

from connections.domain import ConnectionProtocol, ConnectionSpec, ConnectionStatus
from seedwork import DomainError, NotFoundError, Result, ValidationError


class ConnectionResolutionErrorCode(StrEnum):
    """Canonical error codes returned by ``find_active_connection`` & ``resolve_active_connection``."""

    INVALID_CONNECTION_CATEGORY = "INVALID_CONNECTION_CATEGORY"
    CONNECTION_INACTIVE = "CONNECTION_INACTIVE"
    AMBIGUOUS_CONNECTION = "AMBIGUOUS_CONNECTION"
    CONNECTION_MISMATCH = "CONNECTION_MISMATCH"
    CONNECTION_NOT_FOUND = "CONNECTION_NOT_FOUND"


def _normalize_categories(categories: str | Sequence[str]) -> frozenset[str]:
    if isinstance(categories, str):
        clean = categories.strip().upper()
        return frozenset({clean}) if clean else frozenset()
    return frozenset(c.strip().upper() for c in categories if c and c.strip())


def find_active_connection(
    connections: Sequence[ConnectionSpec],
    *,
    categories: str | Sequence[str],
    protocol: ConnectionProtocol,
    slug: str | None = None,
    vendor: str | None = None,
    target_label: str = "external",
) -> Result[ConnectionSpec | None, DomainError]:
    """Find one ACTIVE ``ConnectionSpec`` by category & protocol, returning ``Ok(None)`` if absent.

    Fails closed on inactive, mismatched, or ambiguous connections with canonical
    ``ConnectionResolutionErrorCode`` values.
    """
    allowed_cats = _normalize_categories(categories)
    if not allowed_cats:
        return Result.fail(
            ValidationError(
                code=ConnectionResolutionErrorCode.INVALID_CONNECTION_CATEGORY.value,
                message="At least one non-empty connection category is required.",
                remediation_hint="Pass a valid connection category when resolving endpoints.",
            )
        )

    clean_slug = slug.strip().lower() if slug and slug.strip() else None
    clean_vendor = vendor.strip().lower() if vendor and vendor.strip() else None

    matching = [
        conn
        for conn in connections
        if conn.category.strip().upper() in allowed_cats and conn.protocol is protocol
    ]
    if clean_vendor is not None:
        matching = [conn for conn in matching if conn.vendor.strip().lower() == clean_vendor]

    active = [conn for conn in matching if conn.status is ConnectionStatus.ACTIVE]

    if clean_slug is not None:
        slug_match = next(
            (conn for conn in matching if conn.slug.strip().lower() == clean_slug),
            None,
        )
        if slug_match is not None:
            if slug_match.status is not ConnectionStatus.ACTIVE:
                return Result.fail(
                    ValidationError(
                        code=ConnectionResolutionErrorCode.CONNECTION_INACTIVE.value,
                        message=(
                            f"{target_label} {protocol.value} connection '{slug_match.slug}' "
                            f"is not ACTIVE (status={slug_match.status.value})."
                        ),
                        remediation_hint=(
                            f"Re-activate connection '{slug_match.slug}' in the Connections registry."
                        ),
                    )
                )
            return Result.ok(slug_match)

    if len(active) == 1:
        sole = active[0]
        if (
            clean_slug is not None
            and sole.slug.strip().lower() != clean_slug
            and sole.vendor.strip().lower() != clean_slug
        ):
            return Result.fail(
                ValidationError(
                    code=ConnectionResolutionErrorCode.CONNECTION_MISMATCH.value,
                    message=(
                        f"Requested {target_label} slug '{clean_slug}' does not match active "
                        f"{protocol.value} connection '{sole.slug}' (vendor='{sole.vendor}')."
                    ),
                    remediation_hint=(
                        f"Configure an active {protocol.value} connection matching slug '{clean_slug}'."
                    ),
                )
            )
        return Result.ok(sole)

    if len(active) > 1:
        return Result.fail(
            ValidationError(
                code=ConnectionResolutionErrorCode.AMBIGUOUS_CONNECTION.value,
                message=(
                    f"Multiple active {target_label} {protocol.value} connections exist and none "
                    f"matched slug '{clean_slug or ''}'."
                ),
                remediation_hint="Configure an explicit connection slug to disambiguate routing.",
            )
        )

    if matching:
        return Result.fail(
            ValidationError(
                code=ConnectionResolutionErrorCode.CONNECTION_INACTIVE.value,
                message=(
                    f"Configured {target_label} {protocol.value} connection(s) are inactive; "
                    "refusing silent fallback."
                ),
                remediation_hint=f"Re-activate an {target_label} {protocol.value} connection.",
            )
        )

    return Result.ok(None)


def resolve_active_connection(
    connections: Sequence[ConnectionSpec],
    *,
    categories: str | Sequence[str],
    protocol: ConnectionProtocol,
    slug: str | None = None,
    vendor: str | None = None,
    target_label: str = "external",
) -> Result[ConnectionSpec, DomainError]:
    """Resolve one required ACTIVE ``ConnectionSpec`` (fails closed with ``CONNECTION_NOT_FOUND``)."""
    found_res = find_active_connection(
        connections,
        categories=categories,
        protocol=protocol,
        slug=slug,
        vendor=vendor,
        target_label=target_label,
    )
    if found_res.is_err:
        return Result.fail(found_res.unwrap_err())
    found = found_res.unwrap()
    if found is not None:
        return Result.ok(found)
    allowed_cats = _normalize_categories(categories)
    cats_label = "/".join(sorted(allowed_cats))
    clean_vendor = vendor.strip().lower() if vendor and vendor.strip() else None
    vendor_suffix = f" and vendor '{clean_vendor}'" if clean_vendor is not None else ""
    return Result.fail(
        NotFoundError(
            code=ConnectionResolutionErrorCode.CONNECTION_NOT_FOUND.value,
            message=(
                f"No active {target_label} connection found for category {cats_label}, "
                f"protocol {protocol.value}{vendor_suffix}."
            ),
            remediation_hint=(
                f"Register an active {cats_label} connection using protocol {protocol.value}."
            ),
        )
    )


__all__ = [
    "ConnectionResolutionErrorCode",
    "find_active_connection",
    "resolve_active_connection",
]

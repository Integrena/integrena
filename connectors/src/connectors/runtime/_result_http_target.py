"""SSRF-safe HTTP/Webhook target resolution for outbound result delivery (Root 2)."""

from __future__ import annotations

from collections.abc import Sequence

from connections import ConnectionProtocol, ConnectionSpec, ConnectionStatus
from connectors.runtime.http_delivery import normalized_origin
from security import scrub_string_value
from seedwork import DomainError, NotFoundError, Result, ValidationError


def resolve_result_http_target(
    all_conns: Sequence[ConnectionSpec],
    *,
    source_slug: str,
    connection_category: str,
    batch_id: str,
    source_system: str,
    result_target: str | None,
    error_code_prefix: str = "RESULT",
    target_label: str = "target",
    default_callback_path: str = "/command-callbacks",
) -> Result[tuple[ConnectionSpec | None, str], DomainError]:
    """Resolve and SSRF-validate the HTTP/Webhook endpoint for an outbound result batch."""
    prefix = error_code_prefix.strip().upper() or "RESULT"
    active_http_conns = [
        c
        for c in all_conns
        if c.status is ConnectionStatus.ACTIVE
        and c.category == connection_category
        and c.protocol in (ConnectionProtocol.REST, ConnectionProtocol.WEBHOOK)
    ]
    conn = next((c for c in active_http_conns if c.slug == source_slug), None)
    if conn is None and len(active_http_conns) == 1:
        conn = active_http_conns[0]

    target_url = (result_target or "").strip()
    if not target_url and conn is not None:
        clean_path = (
            default_callback_path
            if default_callback_path.startswith("/")
            else f"/{default_callback_path}"
        )
        target_url = f"{conn.endpoint_url.rstrip('/')}{clean_path}"
    if not target_url:
        return Result.fail(
            NotFoundError(
                code=f"{prefix}_TARGET_NOT_FOUND",
                message=(
                    f"No result_target URL or active {target_label} connection found for batch "
                    f"'{batch_id}' (source_system='{source_system}')."
                ),
                remediation_hint=(
                    f"Provide result_target in the command request or configure an active "
                    f"{target_label} connection."
                ),
            )
        )
    target_origin = normalized_origin(target_url)
    if target_origin is None:
        return Result.fail(
            ValidationError(
                code=f"INVALID_{prefix}_URL",
                message=f"Invalid {target_label} result_target URL '{scrub_string_value(target_url)}'.",
                remediation_hint=(
                    f"Provide an http(s) result URL without credentials matching the registered "
                    f"{target_label} connection."
                ),
            )
        )
    origin_display = f"{target_origin[0]}://{target_origin[1]}:{target_origin[2]}"
    if conn is not None:
        allowed_origins: set[tuple[str, str, int]] = set()
        conn_origin = normalized_origin(conn.endpoint_url)
        if conn_origin is not None:
            allowed_origins.add(conn_origin)
        raw_extra = conn.public_config_json.get("allowed_result_origins")
        if isinstance(raw_extra, list):
            for raw_item in raw_extra:
                if isinstance(raw_item, str):
                    extra_origin = normalized_origin(raw_item)
                    if extra_origin is not None:
                        allowed_origins.add(extra_origin)
        if target_origin not in allowed_origins:
            return Result.fail(
                ValidationError(
                    code=f"{prefix}_ORIGIN_MISMATCH",
                    message=(
                        f"Result URL origin '{origin_display}' "
                        f"does not match registered {target_label} connection '{conn.slug}'."
                    ),
                    remediation_hint=(
                        f"Use the {target_label} connection's configured endpoint origin or "
                        "whitelist it in public_config_json.allowed_result_origins."
                    ),
                )
            )
    elif result_target:
        return Result.fail(
            ValidationError(
                code=f"{prefix}_ORIGIN_MISMATCH",
                message=(
                    f"Cannot send result to untrusted origin '{origin_display}' without a matching "
                    f"active {target_label} connection for source_system '{source_system}'."
                ),
                remediation_hint=(
                    f"Register an active {target_label} connection matching the result URL origin."
                ),
            )
        )
    return Result.ok((conn, target_url))


__all__ = ["resolve_result_http_target"]

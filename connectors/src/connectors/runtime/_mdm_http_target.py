"""SSRF-safe HTTP target resolution for MDM outbound result delivery."""

from __future__ import annotations

from collections.abc import Sequence

from connections import ConnectionProtocol, ConnectionSpec, ConnectionStatus
from connectors.runtime.http_delivery import normalized_origin
from security import scrub_string_value
from seedwork import DomainError, NotFoundError, Result, ValidationError


def resolve_mdm_http_target(
    all_conns: Sequence[ConnectionSpec],
    *,
    source_slug: str,
    mdm_category: str,
    batch_id: str,
    source_system: str,
    result_target: str | None,
) -> Result[tuple[ConnectionSpec | None, str], DomainError]:
    """Resolve and SSRF-validate the HTTP/Webhook endpoint for an MDM result batch."""
    active_mdm_http_conns = [
        c
        for c in all_conns
        if c.status is ConnectionStatus.ACTIVE
        and c.category == mdm_category
        and c.protocol in (ConnectionProtocol.REST, ConnectionProtocol.WEBHOOK)
    ]
    mdm_conn = next((c for c in active_mdm_http_conns if c.slug == source_slug), None)
    if mdm_conn is None and len(active_mdm_http_conns) == 1:
        mdm_conn = active_mdm_http_conns[0]

    target_url = (result_target or "").strip()
    if not target_url and mdm_conn is not None:
        target_url = f"{mdm_conn.endpoint_url.rstrip('/')}/command-callbacks"
    if not target_url:
        return Result.fail(
            NotFoundError(
                code="MDM_RESULT_TARGET_NOT_FOUND",
                message=(
                    f"No result_target URL or active MDM connection found for batch "
                    f"'{batch_id}' (source_system='{source_system}')."
                ),
                remediation_hint=(
                    "Provide result_target in the command request or configure an active MDM connection."
                ),
            )
        )
    target_origin = normalized_origin(target_url)
    if target_origin is None:
        return Result.fail(
            ValidationError(
                code="INVALID_MDM_RESULT_URL",
                message=f"Invalid MDM result_target URL '{scrub_string_value(target_url)}'.",
                remediation_hint=(
                    "Provide an http(s) result URL without credentials matching the registered MDM connection."
                ),
            )
        )
    origin_display = f"{target_origin[0]}://{target_origin[1]}:{target_origin[2]}"
    if mdm_conn is not None:
        allowed_origins: set[tuple[str, str, int]] = set()
        conn_origin = normalized_origin(mdm_conn.endpoint_url)
        if conn_origin is not None:
            allowed_origins.add(conn_origin)
        raw_extra = mdm_conn.public_config_json.get("allowed_result_origins")
        if isinstance(raw_extra, list):
            for raw_item in raw_extra:
                if isinstance(raw_item, str):
                    extra_origin = normalized_origin(raw_item)
                    if extra_origin is not None:
                        allowed_origins.add(extra_origin)
        if target_origin not in allowed_origins:
            return Result.fail(
                ValidationError(
                    code="MDM_RESULT_ORIGIN_MISMATCH",
                    message=(
                        f"Result URL origin '{origin_display}' "
                        f"does not match registered MDM connection '{mdm_conn.slug}'."
                    ),
                    remediation_hint=(
                        "Use the MDM connection's configured endpoint origin or whitelist it in "
                        "public_config_json.allowed_result_origins."
                    ),
                )
            )
    elif result_target:
        return Result.fail(
            ValidationError(
                code="MDM_RESULT_ORIGIN_MISMATCH",
                message=(
                    f"Cannot send result to untrusted origin '{origin_display}' without a matching "
                    f"active MDM connection for source_system '{source_system}'."
                ),
                remediation_hint="Register an active MDM connection matching the result URL origin.",
            )
        )
    return Result.ok((mdm_conn, target_url))


__all__ = ["resolve_mdm_http_target"]

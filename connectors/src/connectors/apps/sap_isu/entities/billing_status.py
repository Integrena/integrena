"""Fail-closed domain-agnostic ERP/CIS live billing-status REST client (Root 2)."""

from __future__ import annotations

from dataclasses import dataclass

from connections import (
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSecretLookupPort,
    ConnectionSpec,
    ConnectionStatus,
    PlatformConnectionCategory,
    resolve_connection_auth,
)
from connectors.runtime.http_delivery import encode_json_bytes, sanitize_header_value
from connectors.runtime.rest_query import BatchKeyLookupClientPort
from http_client import HttpClientPort, OAuth2TokenManagerPort
from http_client.response_parsing import (
    build_http_status_failure,
    is_success_http_status,
    try_parse_json_dict,
)
from seedwork import DomainError, JsonDict, Result, TransientError, ValidationError

_CIS_BILLING_CHUNK_SIZE = 250


@dataclass(frozen=True)
class CisBillingAccountWireDto:
    """Wire snapshot returned by a SAP IS-U / CIS ``/accounts/billing-status`` API."""

    account_number: str
    is_paid_in_full: bool
    is_life_support: bool
    is_critical_infrastructure: bool
    has_active_dispute_or_payment_plan: bool

    def to_wire_dict(self) -> JsonDict:
        """Convert wire DTO to a plain JSON dict for pure downstream mappers."""
        return {
            "account_number": self.account_number,
            "is_paid_in_full": self.is_paid_in_full,
            "is_life_support": self.is_life_support,
            "is_critical_infrastructure": self.is_critical_infrastructure,
            "has_active_dispute_or_payment_plan": self.has_active_dispute_or_payment_plan,
        }


def _strict_cis_bool(item: JsonDict, key: str) -> bool | None:
    if key not in item or item[key] is None:
        return False
    val = item[key]
    return val if isinstance(val, bool) else None


def _resolve_cis_billing_endpoint(base_url: str) -> str:
    trimmed = base_url.strip().rstrip("/")
    if trimmed.endswith("/billing-status"):
        return trimmed
    return f"{trimmed}/accounts/billing-status"


def _select_cis_connection(
    all_conns: tuple[ConnectionSpec, ...],
) -> Result[ConnectionSpec, DomainError]:
    erp_rest_conns = [
        c
        for c in all_conns
        if c.status is ConnectionStatus.ACTIVE
        and c.category == PlatformConnectionCategory.ERP.value
        and c.protocol is ConnectionProtocol.REST
    ]
    role_explicit = [
        c
        for c in erp_rest_conns
        if str(c.public_config_json.get("role") or "").strip().lower() == "cis"
    ]
    if len(role_explicit) == 1:
        return Result.ok(role_explicit[0])
    if len(role_explicit) > 1:
        return Result.fail(
            ValidationError(
                code="AMBIGUOUS_CIS_CONNECTION",
                message="Multiple active REST ERP connections carry public_config_json.role='cis'.",
                remediation_hint=(
                    "Set public_config_json.role = 'cis' on exactly one authoritative CIS connection."
                ),
            )
        )
    cis_heuristic = [
        c
        for c in erp_rest_conns
        if any(
            tok in c.slug.lower() or tok in c.vendor.lower() for tok in ("cis", "isu", "billing")
        )
    ]
    if len(cis_heuristic) == 1:
        return Result.ok(cis_heuristic[0])
    if len(cis_heuristic) == 0 and len(erp_rest_conns) == 1:
        return Result.ok(erp_rest_conns[0])
    if len(cis_heuristic) > 1 or len(erp_rest_conns) > 1:
        return Result.fail(
            ValidationError(
                code="AMBIGUOUS_CIS_CONNECTION",
                message=(
                    "Multiple active REST ERP/CIS connections found; cannot disambiguate live billing source."
                ),
                remediation_hint=(
                    "Set public_config_json.role = 'cis' on the authoritative CIS billing connection."
                ),
            )
        )
    return Result.fail(
        TransientError(
            code="CIS_CONNECTION_UNAVAILABLE",
            message="No active REST CIS/Billing connection configured for live payment recheck.",
            remediation_hint="Configure an active CIS REST connection (e.g. SAP IS-U).",
        )
    )


class CisBillingStatusClient(BatchKeyLookupClientPort):
    """Fail-closed live CIS/ERP billing-status REST client (zero vertical domain imports)."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        http_client: HttpClientPort,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = False,
    ) -> None:
        self._connections = connection_repo
        self._http = http_client
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured

    async def fetch_billing_status_wire(
        self,
        account_numbers: tuple[str, ...],
        *,
        correlation_id: str,
    ) -> Result[dict[str, CisBillingAccountWireDto], DomainError]:
        cleaned = tuple(dict.fromkeys(a.strip() for a in account_numbers if a.strip()))
        if not cleaned:
            return Result.ok({})

        all_conns = await self._connections.list_connections()
        conn_res = _select_cis_connection(all_conns)
        if conn_res.is_err:
            return Result.fail(conn_res.unwrap_err())
        cis_conn = conn_res.unwrap()

        auth_res = await resolve_connection_auth(
            connection_id=cis_conn.id,
            auth_type=cis_conn.auth_type,
            secret_ref=cis_conn.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_configured=self._mtls_configured,
        )
        if auth_res.is_err:
            return Result.fail(auth_res.unwrap_err())
        resolved_auth = auth_res.unwrap()

        endpoint_url = _resolve_cis_billing_endpoint(cis_conn.endpoint_url)
        headers: dict[str, str] = {
            **resolved_auth.headers,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Correlation-Id": sanitize_header_value(correlation_id),
        }
        snapshots: dict[str, CisBillingAccountWireDto] = {}
        for offset in range(0, len(cleaned), _CIS_BILLING_CHUNK_SIZE):
            acct_chunk = cleaned[offset : offset + _CIS_BILLING_CHUNK_SIZE]
            body = encode_json_bytes({"account_numbers": list(acct_chunk)})
            resp_res = await self._http.request(
                "POST",
                endpoint_url,
                headers=headers,
                content=body,
            )
            if resp_res.is_err:
                return Result.fail(resp_res.unwrap_err())
            snap = resp_res.unwrap()
            resp_json = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                failure = build_http_status_failure(
                    error_code_prefix="CIS_BILLING",
                    target_label=f"CIS {cis_conn.slug}",
                    snapshot=snap,
                    resp_json=resp_json,
                )
                return Result.fail(failure.error)

            raw_accounts = resp_json.get("accounts")
            if not isinstance(raw_accounts, list):
                return Result.fail(
                    TransientError(
                        code="CIS_BILLING_INVALID_RESPONSE",
                        message="CIS billing-status response is missing 'accounts' list.",
                        remediation_hint="Verify CIS /accounts/billing-status JSON contract.",
                    )
                )
            for item in raw_accounts:
                if not isinstance(item, dict):
                    continue
                raw_acct = item.get("account_number")
                if not isinstance(raw_acct, str) or not raw_acct.strip():
                    continue
                acct = raw_acct.strip()
                is_paid = _strict_cis_bool(item, "is_paid_in_full")
                is_life = _strict_cis_bool(item, "is_life_support")
                is_crit = _strict_cis_bool(item, "is_critical_infrastructure")
                has_dispute = _strict_cis_bool(item, "has_active_dispute_or_payment_plan")
                if is_paid is None or is_life is None or is_crit is None or has_dispute is None:
                    return Result.fail(
                        TransientError(
                            code="CIS_BILLING_INVALID_RESPONSE",
                            message=(
                                f"CIS billing-status returned non-boolean flag for account '{acct}'."
                            ),
                            remediation_hint="Ensure CIS /accounts/billing-status returns JSON booleans.",
                        )
                    )
                snapshots[acct] = CisBillingAccountWireDto(
                    account_number=acct,
                    is_paid_in_full=is_paid,
                    is_life_support=is_life,
                    is_critical_infrastructure=is_crit,
                    has_active_dispute_or_payment_plan=has_dispute,
                )
        return Result.ok(snapshots)

    async def fetch_records_by_keys(
        self,
        keys: tuple[str, ...],
        *,
        correlation_id: str,
    ) -> Result[dict[str, JsonDict], DomainError]:
        """BatchKeyLookupClientPort implementation returning plain JSON dicts by account number."""
        res = await self.fetch_billing_status_wire(keys, correlation_id=correlation_id)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        return Result.ok({acct: dto.to_wire_dict() for acct, dto in res.unwrap().items()})


__all__ = [
    "CisBillingAccountWireDto",
    "CisBillingStatusClient",
]

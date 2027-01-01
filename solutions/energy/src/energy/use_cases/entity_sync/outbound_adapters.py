"""OCP HTTP outbound adapters for Consumer 2-Way CRUD dispatch across Indian DISCOM apps."""

from __future__ import annotations

import json
from collections.abc import Mapping
from types import MappingProxyType

from energy.use_cases.entity_sync.contracts import (
    ConsumerTargetAppSlug,
    EntitySyncErrorCode,
    EntitySyncOutboundIntent,
)
from energy.use_cases.entity_sync.ports import EntityOutboundAdapterPort, OutboundAdapterReceipt
from entity_map import GemOperation
from http_client import HttpClientPort
from seedwork import DomainError, JsonDict, Result, UpstreamFailureError

_APP_ENDPOINTS: Mapping[str, str] = MappingProxyType(
    {
        ConsumerTargetAppSlug.SAP_ISU.value: "/api/v1/consumers",
        ConsumerTargetAppSlug.ORACLE_MDM.value: "/api/v1/accounts",
        ConsumerTargetAppSlug.OMS.value: "/api/v1/customers",
        ConsumerTargetAppSlug.CONSUMER_PORTAL.value: "/api/v1/users",
    }
)

_APP_DISPLAY_NAMES: Mapping[str, str] = MappingProxyType(
    {
        ConsumerTargetAppSlug.SAP_ISU.value: "SAP IS-U",
        ConsumerTargetAppSlug.ORACLE_MDM.value: "Oracle MDM",
        ConsumerTargetAppSlug.OMS.value: "OMS",
        ConsumerTargetAppSlug.CONSUMER_PORTAL.value: "Consumer Portal",
    }
)


def _friendly_app_name(app_slug: str) -> str:
    return _APP_DISPLAY_NAMES.get(app_slug, app_slug.replace("_", " ").title())


_HTTP_FAILURE_TEMPLATES: Mapping[int, tuple[str, str]] = MappingProxyType(
    {
        400: (
            "{app} rejected this consumer record because one or more fields are invalid.",
            "Check the response details below to see which field failed, fix the data, and click Replay.",
        ),
        401: (
            "{app} rejected the connection credentials (authentication failed).",
            "Update or re-test the credentials for {app} in Connections, then click Replay.",
        ),
        403: (
            "{app} rejected the connection credentials (authentication failed).",
            "Update or re-test the credentials for {app} in Connections, then click Replay.",
        ),
        404: (
            "{app} could not find this consumer record.",
            "Verify the consumer exists in {app}, or run an Initial Push to recreate it.",
        ),
        408: (
            "{app} did not respond in time (connection timed out).",
            "Wait a moment for {app} to recover, then click Replay — no data was lost.",
        ),
        422: (
            "{app} rejected this consumer record because one or more fields are invalid.",
            "Check the response details below to see which field failed, fix the data, and click Replay.",
        ),
        429: (
            "{app} temporarily limited incoming requests (rate limit reached).",
            "Wait a moment and click Replay — no data was lost.",
        ),
        504: (
            "{app} did not respond in time (connection timed out).",
            "Wait a moment for {app} to recover, then click Replay — no data was lost.",
        ),
    }
)


def _describe_http_failure(app_name: str, status_code: int) -> tuple[str, str]:
    template = _HTTP_FAILURE_TEMPLATES.get(status_code)
    if template is not None:
        return template[0].format(app=app_name), template[1].format(app=app_name)
    if status_code >= 500:
        return (
            f"{app_name} is temporarily unavailable (service error).",
            f"Wait until {app_name} is back online, then click Replay — no data was lost.",
        )
    return (
        f"{app_name} could not accept this consumer update (status {status_code}).",
        "Review the destination response below and click Replay once resolved.",
    )


def _decode_json_dict(raw_bytes: bytes) -> JsonDict | None:
    if not raw_bytes:
        return None
    try:
        decoded: object = json.loads(raw_bytes.decode("utf-8"))
        if isinstance(decoded, dict):
            return {str(k): v for k, v in decoded.items()}
        if isinstance(decoded, list):
            return {"items": decoded}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return None


def _extract_external_id(
    response_json: JsonDict | None, *, fallback_id: str | None, fallback_account: str
) -> str:
    if response_json is not None:
        for key in ("external_id", "id", "bp_number", "account_id", "customer_id", "user_id"):
            val = response_json.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    return fallback_id or fallback_account


class HttpConsumerOutboundAdapter(EntityOutboundAdapterPort):
    """REST outbound adapter stamping Idempotency-Key + X-Integrena-Origin-Trace-Id."""

    def __init__(
        self,
        *,
        app_slug: str,
        endpoint_path: str,
        http_client: HttpClientPort,
    ) -> None:
        self._app_slug = app_slug
        self._endpoint_path = endpoint_path
        self._http = http_client

    @property
    def app_slug(self) -> str:
        return self._app_slug

    async def dispatch_consumer(
        self,
        *,
        base_url: str,
        intent: EntitySyncOutboundIntent,
        auth_headers: Mapping[str, str] | None,
    ) -> Result[OutboundAdapterReceipt, DomainError]:
        clean_base = base_url.rstrip("/")
        url = f"{clean_base}{self._endpoint_path}"
        if intent.operation is GemOperation.DELETE:
            method = "DELETE"
            if intent.target_external_id:
                url = f"{url}/{intent.target_external_id}"
            body: JsonDict | None = None
        elif intent.operation is GemOperation.UPDATE and intent.target_external_id:
            method = "PATCH"
            url = f"{url}/{intent.target_external_id}"
            body = dict(intent.canonical_fields)
        else:
            method = "POST"
            body = dict(intent.canonical_fields)

        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "Idempotency-Key": intent.idempotency_key,
            "X-Integrena-Origin-Trace-Id": intent.origin_trace_id,
            "X-Integrena-Group-Id": intent.group_id,
        }
        if auth_headers:
            headers.update(auth_headers)

        resp_res = await self._http.request(
            method,
            url,
            headers=headers,
            json_body=body,
        )
        if resp_res.is_err:
            return Result.fail(resp_res.unwrap_err())
        snap = resp_res.unwrap()
        app_name = _friendly_app_name(self._app_slug)
        if snap.status_code in (401, 403):
            message, hint = _describe_http_failure(app_name, snap.status_code)
            return Result.fail(
                UpstreamFailureError(
                    code=EntitySyncErrorCode.UPSTREAM_TARGET_AUTH_REJECTED.value,
                    message=message,
                    remediation_hint=hint,
                )
            )
        if snap.status_code >= 400:
            message, hint = _describe_http_failure(app_name, snap.status_code)
            return Result.fail(
                UpstreamFailureError(
                    code=f"UPSTREAM_HTTP_{snap.status_code}",
                    message=message,
                    remediation_hint=hint,
                )
            )
        resp_json = _decode_json_dict(snap.body_bytes)
        account_fallback = str(intent.canonical_fields.get("account_number", intent.group_id))
        external_id = _extract_external_id(
            resp_json,
            fallback_id=intent.target_external_id,
            fallback_account=account_fallback,
        )
        return Result.ok(
            OutboundAdapterReceipt(
                external_id=external_id,
                http_status_code=snap.status_code,
                response_payload_json=resp_json,
            )
        )


def build_consumer_outbound_adapters(
    http_client: HttpClientPort,
) -> Mapping[str, EntityOutboundAdapterPort]:
    """Return the immutable OCP registry of Consumer outbound REST adapters."""
    return MappingProxyType(
        {
            slug: HttpConsumerOutboundAdapter(
                app_slug=slug,
                endpoint_path=path,
                http_client=http_client,
            )
            for slug, path in _APP_ENDPOINTS.items()
        }
    )


__all__ = [
    "HttpConsumerOutboundAdapter",
    "build_consumer_outbound_adapters",
]

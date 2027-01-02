"""Generic industry-agnostic HTTP outbound adapter with plain-English failure messages."""

from __future__ import annotations

import json
from collections.abc import Mapping
from types import MappingProxyType

from entity_map import GemOperation
from entity_sync.contracts import EntitySyncErrorCode, EntitySyncOutboundIntent
from entity_sync.ports import EntityOutboundAdapterPort, OutboundAdapterReceipt
from http_client import HttpClientPort
from seedwork import DomainError, JsonDict, Result, UpstreamFailureError

_EXTERNAL_ID_CANDIDATE_KEYS: tuple[str, ...] = (
    "external_id",
    "id",
    "record_id",
    "account_id",
    "customer_id",
    "user_id",
    "order_id",
    "reference_id",
)

_HTTP_FAILURE_TEMPLATES: Mapping[int, tuple[str, str]] = MappingProxyType(
    {
        400: (
            "{app} rejected this {entity} record because one or more fields are invalid.",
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
            "{app} could not find this {entity} record.",
            "Verify the {entity} exists in {app}, or run an Initial Push to recreate it.",
        ),
        408: (
            "{app} did not respond in time (connection timed out).",
            "Wait a moment for {app} to recover, then click Replay — no data was lost.",
        ),
        422: (
            "{app} rejected this {entity} record because one or more fields are invalid.",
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


def _friendly_label(raw: str) -> str:
    return raw.replace("_", " ").replace("-", " ").strip().lower() or "entity"


def _friendly_app_name(app_slug: str, override: str | None) -> str:
    if override is not None and override.strip():
        return override.strip()
    return app_slug.replace("_", " ").replace("-", " ").strip().title() or "Destination app"


def _describe_http_failure(app_name: str, entity_label: str, status_code: int) -> tuple[str, str]:
    template = _HTTP_FAILURE_TEMPLATES.get(status_code)
    if template is not None:
        return (
            template[0].format(app=app_name, entity=entity_label),
            template[1].format(app=app_name, entity=entity_label),
        )
    if status_code >= 500:
        return (
            f"{app_name} is temporarily unavailable (service error).",
            f"Wait until {app_name} is back online, then click Replay — no data was lost.",
        )
    return (
        f"{app_name} could not accept this {entity_label} update (status {status_code}).",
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
    response_json: JsonDict | None, *, fallback_id: str | None, fallback_natural_key: str
) -> str:
    if response_json is not None:
        for key in _EXTERNAL_ID_CANDIDATE_KEYS:
            val = response_json.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    return fallback_id or fallback_natural_key


class HttpEntityOutboundAdapter(EntityOutboundAdapterPort):
    """Generic REST outbound adapter stamping Idempotency-Key + Origin-Trace-Id for any entity."""

    def __init__(self, *, http_client: HttpClientPort) -> None:
        self._http = http_client

    async def dispatch_entity(
        self,
        *,
        base_url: str,
        endpoint_path: str,
        intent: EntitySyncOutboundIntent,
        payload_fields: JsonDict,
        auth_headers: Mapping[str, str] | None,
        app_display_name: str | None = None,
    ) -> Result[OutboundAdapterReceipt, DomainError]:
        clean_base = base_url.rstrip("/")
        clean_path = endpoint_path if endpoint_path.startswith("/") else f"/{endpoint_path}"
        url = f"{clean_base}{clean_path}"
        if intent.operation is GemOperation.DELETE:
            method = "DELETE"
            if intent.target_external_id:
                url = f"{url}/{intent.target_external_id}"
            body: JsonDict | None = None
        elif intent.operation is GemOperation.UPDATE and intent.target_external_id:
            method = "PATCH"
            url = f"{url}/{intent.target_external_id}"
            body = dict(payload_fields)
        else:
            method = "POST"
            body = dict(payload_fields)

        headers: dict[str, str] = {
            "Content-Type": "application/json",
            "Idempotency-Key": intent.idempotency_key,
            "X-Integrena-Origin-Trace-Id": intent.origin_trace_id,
            "X-Integrena-Group-Id": intent.group_id,
            "X-Integrena-Entity-Type": intent.entity_type,
        }
        if auth_headers:
            headers.update(auth_headers)

        resp_res = await self._http.request(method, url, headers=headers, json_body=body)
        if resp_res.is_err:
            return Result.fail(resp_res.unwrap_err())
        snap = resp_res.unwrap()
        app_name = _friendly_app_name(intent.target_app_slug, app_display_name)
        entity_label = _friendly_label(intent.entity_type)
        if snap.status_code in (401, 403):
            message, hint = _describe_http_failure(app_name, entity_label, snap.status_code)
            return Result.fail(
                UpstreamFailureError(
                    code=EntitySyncErrorCode.UPSTREAM_TARGET_AUTH_REJECTED.value,
                    message=message,
                    remediation_hint=hint,
                )
            )
        if snap.status_code >= 400:
            message, hint = _describe_http_failure(app_name, entity_label, snap.status_code)
            return Result.fail(
                UpstreamFailureError(
                    code=f"UPSTREAM_HTTP_{snap.status_code}",
                    message=message,
                    remediation_hint=hint,
                )
            )
        resp_json = _decode_json_dict(snap.body_bytes)
        external_id = _extract_external_id(
            resp_json,
            fallback_id=intent.target_external_id,
            fallback_natural_key=intent.natural_key or intent.group_id,
        )
        return Result.ok(
            OutboundAdapterReceipt(
                external_id=external_id,
                http_status_code=snap.status_code,
                response_payload_json=resp_json,
            )
        )


__all__ = ["HttpEntityOutboundAdapter"]

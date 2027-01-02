"""Stateless SAP IS-U OData v2/v4 connector client with entity-ID extraction and GEM crosswalk."""

from __future__ import annotations

import json
from urllib.parse import quote

from connectors.apps.sap_isu._odata import (
    ENTITY_SET_RE,
    extract_sap_odata_entity_id,
    extract_sap_skiptoken,
)
from connectors.contracts import (
    MAX_DECLARATIVE_PAGE_SIZE,
    ConnectorClientPort,
    WireBatchDispatchRequest,
    WireEntityPage,
    WireOperationReceipt,
    WireOperationRequest,
)
from connectors.runtime.context import ConnectorClientBuildContext, to_delivery_failure
from connectors.runtime.headers import (
    ensure_aware_utc,
    merge_outbound_headers,
    resolve_relative_endpoint,
)
from connectors.runtime.rest_dispatch import execute_claim_check_rest_batch
from delivery_ledger.domain import (
    DeliveryExecutionRequest,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from entity_map.domain import GlobalEntityMapEntry
from http_client.response_parsing import (
    build_http_status_failure,
    is_success_http_status,
    try_parse_json_dict,
    validate_endpoint_url_format,
)
from seedwork import DomainError, JsonDict, Result, ValidationError


class SapIsuConnectorClient:
    """Stateless SAP IS-U OData v2/v4 client implementing ``ConnectorClientPort``."""

    def __init__(self, *, ctx: ConnectorClientBuildContext) -> None:
        self._ctx = ctx
        self._base_url = validate_endpoint_url_format(
            ctx.connection.endpoint_url, field_name="endpoint_url"
        )

    @property
    def vendor(self) -> str:
        return "sap_isu"

    async def check_connection(self) -> Result[str, DomainError]:
        url_res = resolve_relative_endpoint(self._base_url, "/health")
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())
        resp_res = await self._ctx.http_client.request(
            "GET",
            url_res.unwrap(),
            headers=dict(self._ctx.resolved_auth.headers),
        )
        if resp_res.is_err:
            return Result.fail(resp_res.unwrap_err())
        snap = resp_res.unwrap()
        if not is_success_http_status(snap.status_code):
            return Result.fail(
                build_http_status_failure(
                    error_code_prefix="SAP_ISU",
                    target_label="SAP IS-U health",
                    snapshot=snap,
                    resp_json=try_parse_json_dict(snap.body_bytes),
                ).error
            )
        return Result.ok(f"HTTP {snap.status_code} OK (sap_isu)")

    async def fetch_entity_page(
        self,
        entity_name: str,
        *,
        cursor: str | None = None,
        page_size: int = 100,
    ) -> Result[WireEntityPage, DomainError]:
        clean_entity = entity_name.strip()
        if not clean_entity or not ENTITY_SET_RE.fullmatch(clean_entity):
            return Result.fail(
                ValidationError(
                    code="INVALID_ODATA_ENTITY_SET",
                    message=f"Invalid OData entity set '{entity_name}'.",
                    remediation_hint="Provide a valid SAP OData entity set name.",
                )
            )
        if isinstance(page_size, bool) or page_size <= 0 or page_size > MAX_DECLARATIVE_PAGE_SIZE:
            return Result.fail(
                ValidationError(
                    code="INVALID_PAGE_SIZE",
                    message=f"page_size must be between 1 and {MAX_DECLARATIVE_PAGE_SIZE}.",
                    remediation_hint="Specify a positive page_size within platform bounds.",
                )
            )
        url_res = resolve_relative_endpoint(
            self._base_url, f"/odata/{quote(clean_entity, safe='')}"
        )
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())
        clean_cursor = cursor.strip() if cursor and cursor.strip() else None
        params: dict[str, str] = {"$top": str(page_size), "$format": "json"}
        if clean_cursor is not None:
            params["$skiptoken"] = clean_cursor
        resp_res = await self._ctx.http_client.request(
            "GET",
            url_res.unwrap(),
            headers=dict(self._ctx.resolved_auth.headers),
            params=params,
        )
        if resp_res.is_err:
            return Result.fail(resp_res.unwrap_err())
        snap = resp_res.unwrap()
        if not is_success_http_status(snap.status_code):
            return Result.fail(
                build_http_status_failure(
                    error_code_prefix="SAP_ISU",
                    target_label=f"SAP IS-U OData '{clean_entity}'",
                    snapshot=snap,
                    resp_json=try_parse_json_dict(snap.body_bytes),
                ).error
            )
        parsed = try_parse_json_dict(snap.body_bytes)
        raw_rows: object = parsed.get("value")
        odata_d = parsed.get("d")
        if raw_rows is None and isinstance(odata_d, dict):
            raw_rows = odata_d.get("results")
        records = (
            tuple(r for r in raw_rows if isinstance(r, dict)) if isinstance(raw_rows, list) else ()
        )
        raw_next: object = parsed.get("@odata.nextLink")
        if raw_next is None and isinstance(odata_d, dict):
            raw_next = odata_d.get("__next")
        next_cursor = extract_sap_skiptoken(raw_next)
        if clean_cursor is not None and next_cursor == clean_cursor:
            next_cursor = None
        return Result.ok(
            WireEntityPage(
                entity_name=clean_entity,
                records=records,
                next_cursor=next_cursor,
                has_more=next_cursor is not None,
            )
        )

    async def execute_operation(
        self, request: WireOperationRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        if request.endpoint_path is not None:
            entity_set = request.endpoint_path
        else:
            clean_op = request.operation_name.strip()
            if not clean_op or not ENTITY_SET_RE.fullmatch(clean_op):
                return Result.fail(
                    ValidationError(
                        code="INVALID_ODATA_ENTITY_SET",
                        message=f"Invalid OData entity set '{request.operation_name}'.",
                        remediation_hint="Provide a valid SAP OData entity set name or endpoint_path.",
                    )
                )
            entity_set = f"/odata/{quote(clean_op, safe='')}"

        gem_entity_type = str(request.payload.get("_gem_entity_type", "")).strip()
        ext_entity_name = entity_set.rstrip("/").rsplit("/", 1)[-1] or gem_entity_type
        existing_external_id: str | None = None
        if gem_entity_type and request.entity_id and self._ctx.gem_repo is not None:
            gem_entries = await self._ctx.gem_repo.list_by_group_for_connection(
                entity_type=gem_entity_type,
                group_id=request.entity_id,
                connection_id=self._ctx.connection.id,
            )
            if gem_entries:
                existing_external_id = gem_entries[0].external_id

        method = "PATCH" if existing_external_id else "POST"
        if existing_external_id is not None:
            escaped_odata_key = existing_external_id.replace("'", "''")
            target_path = f"{entity_set.rstrip('/')}('{quote(escaped_odata_key, safe='')}')"
        else:
            target_path = entity_set
        url_res = resolve_relative_endpoint(self._base_url, target_path)
        if url_res.is_err:
            return Result.fail(url_res.unwrap_err())

        headers_res = merge_outbound_headers(
            base_headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "X-Correlation-Id": request.correlation_id,
                "Idempotency-Key": request.idempotency_key,
            },
            auth_headers=self._ctx.resolved_auth.headers,
            untrusted_headers=request.extra_headers,
        )
        if headers_res.is_err:
            return Result.fail(headers_res.unwrap_err())
        headers = headers_res.unwrap()

        wire_payload: JsonDict = {
            k: v for k, v in request.payload.items() if not k.startswith("_gem_")
        }
        payload_bytes = json.dumps(wire_payload, sort_keys=True).encode("utf-8")

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            resp_res = await self._ctx.http_client.request(
                method,
                url_res.unwrap(),
                headers=headers,
                content=payload_bytes,
            )
            if resp_res.is_err:
                return Result.fail(to_delivery_failure(resp_res.unwrap_err()))
            snap = resp_res.unwrap()
            resp_json = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                return Result.fail(
                    to_delivery_failure(
                        build_http_status_failure(
                            error_code_prefix="SAP_ISU",
                            target_label="SAP IS-U OData",
                            snapshot=snap,
                            resp_json=resp_json,
                        )
                    )
                )
            ext_id = (
                existing_external_id
                or extract_sap_odata_entity_id(resp_json, snap.headers)
                or f"{self.vendor}:{request.entity_id or request.idempotency_key}"
            )
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=snap.status_code,
                    external_ack_id=ext_id,
                    response_payload_json=resp_json,
                )
            )

        receipt_res = await self._ctx.delivery_executor.execute(
            DeliveryExecutionRequest(
                idempotency_key=request.idempotency_key,
                target_system=self.vendor,
                transport=DeliveryTransport.REST,
                entity_type=request.entity_type,
                entity_id=request.entity_id,
                contains_pii=request.contains_pii,
                correlation_id=request.correlation_id,
                record_count=request.record_count,
                payload_bytes=payload_bytes,
                request_payload_json=wire_payload,
            ),
            _send,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())

        receipt = receipt_res.unwrap()
        resolved_ext_id = (
            receipt.external_ack_id
            or f"{self.vendor}:{request.entity_id or request.idempotency_key}"
        )
        if (
            gem_entity_type
            and request.entity_id
            and self._ctx.gem_repo is not None
            and existing_external_id is None
            and resolved_ext_id
        ):
            entry_res = GlobalEntityMapEntry.create(
                entity_type=gem_entity_type,
                group_id=request.entity_id,
                canonical_row_id=request.entity_id,
                connection_id=self._ctx.connection.id,
                external_system=self.vendor,
                external_entity=ext_entity_name,
                external_id=resolved_ext_id,
                last_trace_id=request.correlation_id,
                now_utc=ensure_aware_utc(self._ctx.clock),
            )
            if entry_res.is_err:
                return Result.fail(entry_res.unwrap_err())
            gem_res = await self._ctx.gem_repo.upsert(entry_res.unwrap())
            if gem_res.is_err:
                return Result.fail(gem_res.unwrap_err())

        return Result.ok(
            WireOperationReceipt(
                vendor=self.vendor,
                external_id=resolved_ext_id,
                accepted_at_utc=receipt.delivered_at_utc or ensure_aware_utc(self._ctx.clock),
                http_status_code=receipt.http_status_code or 200,
                delivery_ledger_id=receipt.delivery_ledger_id,
                response_payload=dict(receipt.response_payload_json or {}),
            )
        )

    async def deliver_batch(
        self, request: WireBatchDispatchRequest
    ) -> Result[WireOperationReceipt, DomainError]:
        if self._ctx.claim_check_router is None:
            return Result.fail(
                ValidationError(
                    code="CLAIM_CHECK_ROUTER_UNAVAILABLE",
                    message="ClaimCheckPort is required for SAP IS-U batch delivery.",
                    remediation_hint="Inject ClaimCheckPort into ConnectorClientRegistry.",
                )
            )
        return await execute_claim_check_rest_batch(
            vendor=self.vendor,
            endpoint_url=self._base_url,
            http_client=self._ctx.http_client,
            claim_check_router=self._ctx.claim_check_router,
            delivery_executor=self._ctx.delivery_executor,
            request=request,
            auth_headers=self._ctx.resolved_auth.headers,
            clock=self._ctx.clock,
        )


def build_client(ctx: ConnectorClientBuildContext) -> Result[ConnectorClientPort, DomainError]:
    """Factory referenced by ``connectors.apps.sap_isu.manifest``."""
    return Result.ok(SapIsuConnectorClient(ctx=ctx))


__all__ = ["SapIsuConnectorClient", "build_client", "extract_sap_odata_entity_id"]

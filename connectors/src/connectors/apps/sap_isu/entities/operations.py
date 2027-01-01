"""SAP IS-U OData entity upsert operations (Two-Phase Delivery Ledger + optional GEM crosswalk)."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from datetime import UTC, datetime
from urllib.parse import quote

import structlog

from connectors.apps.sap_isu._odata import extract_sap_odata_entity_id
from connectors.runtime.outbound import ErpSyncResult, to_delivery_failure
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from entity_map import GlobalEntityMapEntry, GlobalEntityMapRepositoryPort
from http_client import HttpClientPort
from http_client.response_parsing import (
    build_http_status_failure,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
    validate_endpoint_url_format,
)
from seedwork import ConflictError, DomainError, JsonDict, Result, utc_now

logger = structlog.get_logger(__name__)

SAP_ISU_SYSTEM_KEY = "sap_isu"
SAP_SERVICE_ORDERS_PATH = "/sap/opu/odata/sap/ISU_SERVICE_ORDER_SRV/ServiceOrders"
SAP_WORK_ORDERS_PATH = "/sap/opu/odata/sap/ISU_WORK_ORDER_SRV/WorkOrders"
SAP_DEVICES_PATH = "/sap/opu/odata/sap/ISU_DEVICE_SRV/Devices"


def _utc_now() -> datetime:
    return utc_now()


def _gem_reconciliation_conflict(
    *,
    message: str,
    remediation_hint: str = (
        "Reconcile global_entity_map using the committed delivery_ledger_id "
        "and external_id without re-posting to SAP IS-U."
    ),
) -> ConflictError:
    return ConflictError(
        code="GEM_SYNC_RECONCILIATION_REQUIRED",
        message=message,
        remediation_hint=remediation_hint,
    )


def _build_sap_odata_request(
    *,
    base_url: str,
    endpoint_path: str,
    existing_external_id: str | None,
    idempotency_key: str,
    correlation_id: str | None,
) -> tuple[str, str, dict[str, str]]:
    headers: dict[str, str] = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "Idempotency-Key": idempotency_key,
    }
    if correlation_id:
        headers["X-Correlation-Id"] = correlation_id
    if existing_external_id is not None:
        odata_escaped = existing_external_id.replace("'", "''")
        escaped_key = quote(odata_escaped, safe="")
        return "PATCH", f"{base_url}{endpoint_path}('{escaped_key}')", headers
    return "POST", f"{base_url}{endpoint_path}", headers


async def _upsert_sap_gem_after_delivery(
    *,
    gem_repo: GlobalEntityMapRepositoryPort,
    connection_id: str,
    target_system: str,
    entity_type: str,
    external_entity: str,
    canonical_id: str,
    delivery_ledger_id: str,
    external_id: str | None,
    payload_sha: str,
    trace_id: str | None,
    now_utc: datetime,
) -> Result[None, DomainError]:
    if not external_id:
        logger.error(
            "sap_isu_post_delivery_missing_external_id_reconciliation_required",
            delivery_ledger_id=delivery_ledger_id,
            canonical_id=canonical_id,
            entity_type=entity_type,
        )
        return Result.fail(
            _gem_reconciliation_conflict(
                message=(
                    f"SAP IS-U committed {entity_type} '{canonical_id}' "
                    f"(delivery_ledger_id='{delivery_ledger_id}'), "
                    "but returned no SAP entity ID in response body or OData-EntityId/Location headers."
                ),
                remediation_hint=(
                    "Query SAP IS-U for the created entity ID and record it in "
                    "global_entity_map without re-posting to SAP IS-U."
                ),
            )
        )
    now = now_utc.astimezone(UTC)
    gem_res = GlobalEntityMapEntry.create(
        entity_type=entity_type,
        group_id=canonical_id,
        canonical_row_id=canonical_id,
        connection_id=connection_id,
        external_system=target_system,
        external_entity=external_entity,
        external_id=external_id,
        now_utc=now,
        last_synced_hash=payload_sha,
        last_synced_at_utc=now,
        last_trace_id=trace_id,
    )
    if gem_res.is_err:
        gem_err = gem_res.unwrap_err()
        logger.error(
            "sap_isu_post_delivery_gem_validation_failed",
            delivery_ledger_id=delivery_ledger_id,
            error_code=gem_err.code,
        )
        return Result.fail(
            _gem_reconciliation_conflict(
                message=f"SAP IS-U committed '{external_id}' ({delivery_ledger_id}), GEM validation failed: {gem_err.message}"
            )
        )
    upsert_res = await gem_repo.upsert(gem_res.unwrap())
    if upsert_res.is_err:
        upsert_err = upsert_res.unwrap_err()
        logger.error(
            "sap_isu_post_delivery_gem_reconciliation_required",
            delivery_ledger_id=delivery_ledger_id,
            error_code=upsert_err.code,
        )
        return Result.fail(
            _gem_reconciliation_conflict(
                message=f"SAP IS-U committed '{external_id}' ({delivery_ledger_id}), GEM upsert failed: {upsert_err.message}"
            )
        )
    return Result.ok(None)


class SapIsuODataEntityClient:
    """Industry-agnostic SAP IS-U OData PATCH/POST entity upsert client with Two-Phase Ledger."""

    def __init__(
        self,
        *,
        base_url: str,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        gem_repo: GlobalEntityMapRepositoryPort | None = None,
        target_system: str = SAP_ISU_SYSTEM_KEY,
        connection_id: str | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._base_url = validate_endpoint_url_format(base_url, field_name="base_url")
        self._http = http_client
        self._delivery = delivery_executor
        self._gem_repo = gem_repo
        self._target_system = target_system
        self._connection_id = (connection_id or target_system).strip()
        self._clock = clock

    @property
    def target_system(self) -> str:
        return self._target_system

    async def resolve_external_id(
        self,
        *,
        entity_type: str,
        canonical_id: str | None,
        override: str | None = None,
    ) -> str | None:
        """Resolve an external SAP ID from override or entity_map crosswalk."""
        if override is not None and override.strip():
            return override.strip()
        if canonical_id and self._gem_repo is not None:
            entries = await self._gem_repo.list_by_group_for_connection(
                entity_type=entity_type,
                group_id=canonical_id,
                connection_id=self._connection_id,
            )
            if entries:
                return entries[0].external_id
        return canonical_id

    async def upsert_entity(
        self,
        *,
        entity_type: str,
        canonical_id: str,
        endpoint_path: str,
        payload: JsonDict,
        idempotency_key: str,
        correlation_id: str | None,
        contains_pii: bool = True,
    ) -> Result[ErpSyncResult, DomainError]:
        """POST or PATCH an OData entity with SHA-256 unchanged-skip, ledger, and GEM upsert."""
        payload_bytes = json.dumps(payload, sort_keys=True).encode("utf-8")
        payload_sha = hashlib.sha256(payload_bytes).hexdigest()
        external_entity = endpoint_path.rstrip("/").rsplit("/", 1)[-1] or entity_type

        existing_gem: GlobalEntityMapEntry | None = None
        if self._gem_repo is not None:
            entries = await self._gem_repo.list_by_group_for_connection(
                entity_type=entity_type,
                group_id=canonical_id,
                connection_id=self._connection_id,
            )
            if entries:
                existing_gem = entries[0]
            if existing_gem is not None and existing_gem.last_synced_hash == payload_sha:
                return Result.ok(
                    ErpSyncResult(
                        delivery_receipt=None,
                        external_entity_id=existing_gem.external_id,
                        payload_sha256=payload_sha,
                        skipped_unchanged=True,
                    )
                )

        http_method, url, headers = _build_sap_odata_request(
            base_url=self._base_url,
            endpoint_path=endpoint_path,
            existing_external_id=existing_gem.external_id if existing_gem is not None else None,
            idempotency_key=idempotency_key,
            correlation_id=correlation_id,
        )

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            resp_res = await self._http.request(
                http_method,
                url,
                headers=headers,
                content=payload_bytes,
            )
            if resp_res.is_err:
                err = resp_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=is_retryable_transport_error(err),
                    )
                )
            snap = resp_res.unwrap()
            resp_json = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                return Result.fail(
                    to_delivery_failure(
                        build_http_status_failure(
                            error_code_prefix="SAP_ISU",
                            target_label=f"SAP IS-U ({entity_type})",
                            snapshot=snap,
                            resp_json=resp_json,
                        )
                    )
                )
            ext_id: str | None = (
                existing_gem.external_id
                if existing_gem is not None
                else extract_sap_odata_entity_id(resp_json, snap.headers)
            )
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=snap.status_code,
                    external_ack_id=ext_id,
                    response_payload_json=resp_json,
                )
            )

        receipt_res = await self._delivery.execute(
            DeliveryExecutionRequest(
                idempotency_key=idempotency_key,
                target_system=self._target_system,
                transport=DeliveryTransport.REST,
                entity_type=entity_type,
                entity_id=canonical_id,
                contains_pii=contains_pii,
                correlation_id=correlation_id,
                record_count=1,
                payload_bytes=payload_bytes,
                request_payload_json=payload,
            ),
            _send,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        external_id = receipt.external_ack_id

        if self._gem_repo is not None:
            gem_sync_res = await _upsert_sap_gem_after_delivery(
                gem_repo=self._gem_repo,
                connection_id=self._connection_id,
                target_system=self._target_system,
                entity_type=entity_type,
                external_entity=external_entity,
                canonical_id=canonical_id,
                delivery_ledger_id=receipt.delivery_ledger_id,
                external_id=external_id,
                payload_sha=payload_sha,
                trace_id=correlation_id,
                now_utc=self._clock(),
            )
            if gem_sync_res.is_err:
                return Result.fail(gem_sync_res.unwrap_err())

        return Result.ok(
            ErpSyncResult(
                delivery_receipt=receipt,
                external_entity_id=external_id,
                payload_sha256=payload_sha,
                skipped_unchanged=False,
            )
        )


__all__ = [
    "SAP_DEVICES_PATH",
    "SAP_ISU_SYSTEM_KEY",
    "SAP_SERVICE_ORDERS_PATH",
    "SAP_WORK_ORDERS_PATH",
    "SapIsuODataEntityClient",
]

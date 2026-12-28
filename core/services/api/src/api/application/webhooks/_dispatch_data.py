"""Pure Layer-1 DATA route dispatcher: Kafka-first untouched raw-byte ingress (zero Temporal)."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime

import structlog

from api.application.webhooks._shared import extract_records
from api.application.webhooks.responses import IngressAcceptedDto
from connections import ConnectionRepositoryPort, SyncMode
from seedwork import (
    ConflictError,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)
from storage import ObjectStoragePort, StorageLayer
from webhooks import (
    DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE,
    INLINE_WEBHOOK_KAFKA_MAX_BYTES,
    DataWebhookEnvelope,
    DataWebhookIngressPort,
    PayloadSemantic,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
    extract_webhook_partition_key,
)

logger = structlog.get_logger(__name__)

_REDACTED_HEADER_PREFIXES: tuple[str, ...] = (
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-auth-token",
)


def _safe_ingress_headers(headers: Mapping[str, str]) -> tuple[tuple[str, str], ...]:
    """Filter out secret credential headers before serializing diagnostic metadata to Kafka."""
    cleaned: list[tuple[str, str]] = []
    for key, value in headers.items():
        low = key.strip().lower()
        if not low or any(low.startswith(prefix) for prefix in _REDACTED_HEADER_PREFIXES):
            continue
        cleaned.append((low, value[:512]))
    return tuple(sorted(cleaned))


async def dispatch_data_route(
    *,
    connection_repo: ConnectionRepositoryPort | None,
    data_webhook_ingress: DataWebhookIngressPort | None,
    object_storage: ObjectStoragePort | None,
    endpoint: WebhookEndpoint,
    route: WebhookEventRoute,
    raw_body: bytes,
    decoded: object,
    headers: Mapping[str, str],
    payload_sha256: str,
    external_dedup_key: str | None,
    trace_id: str,
    correlation_id: str | None,
    event_name: str | None,
    tenant_id: str | None,
    app_slug: str | None,
    now: datetime,
) -> Result[IngressAcceptedDto, DomainError]:
    """Validate DATA route target entity, spill >512 KiB to Bronze S3, and publish raw bytes to Kafka."""
    if connection_repo is None or data_webhook_ingress is None:
        return Result.fail(
            TransientError(
                code=DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE,
                message="DATA webhook Kafka ingress dependencies are not wired on this API runtime.",
                retry_after_seconds=2,
                remediation_hint="Wire connection_repo and data_webhook_ingress on ApiRuntime.",
            )
        )

    records = extract_records(decoded)
    if records is None:
        return Result.fail(
            ValidationError(
                code="INVALID_WEBHOOK_PAYLOAD",
                message="DATA ingress payload must be a JSON object or array of objects.",
                remediation_hint="Send a JSON record object or {'records': [...]} payload.",
            )
        )

    entity = await connection_repo.get_entity_by_id(route.target_ref)
    if entity is None:
        return Result.fail(
            NotFoundError(
                code="CONNECTION_ENTITY_NOT_FOUND",
                message=f"Target sync entity '{route.target_ref}' was not found.",
                remediation_hint="Verify the target_ref on this DATA webhook event route.",
            )
        )

    if (
        endpoint.bound_connection_id is not None
        and entity.connection_id != endpoint.bound_connection_id
    ):
        return Result.fail(
            ConflictError(
                code="ROUTE_ENTITY_CONNECTION_MISMATCH",
                message=(
                    f"Target sync entity '{route.target_ref}' does not belong to bound "
                    f"connection '{endpoint.bound_connection_id}'."
                ),
                remediation_hint="Update this DATA route to target an entity owned by the bound connection.",
            )
        )

    if not entity.is_enabled or entity.sync_mode is not SyncMode.WEBHOOK:
        return Result.fail(
            ConflictError(
                code="WEBHOOK_NOT_ENABLED",
                message=f"Entity '{entity.source_entity_name}' is not enabled for WEBHOOK sync.",
                remediation_hint="Set sync_mode to WEBHOOK on the target entity.",
            )
        )

    inline_raw: bytes | None = raw_body
    bronze_uri: str | None = None
    if len(raw_body) > INLINE_WEBHOOK_KAFKA_MAX_BYTES:
        if object_storage is None:
            return Result.fail(
                TransientError(
                    code="INGRESS_OBJECT_STORAGE_UNAVAILABLE",
                    message="ObjectStoragePort is required to spill DATA webhooks > 512 KiB.",
                    retry_after_seconds=2,
                    remediation_hint="Configure object_storage on ApiRuntime.",
                )
            )
        spill_res = await object_storage.put_partitioned(
            layer=StorageLayer.BRONZE,
            stream_name=f"ingress-{endpoint.endpoint_slug}",
            batch_id=trace_id,
            data=raw_body,
            extension="json",
            content_type="application/json",
            partition_date_utc=now,
        )
        if spill_res.is_err:
            return Result.fail(spill_res.unwrap_err())
        bronze_uri = spill_res.unwrap()
        inline_raw = None

    partition_key = extract_webhook_partition_key(
        connection_id=entity.connection_id,
        entity_id=entity.id,
        records=records,
        tenant_id=tenant_id,
    )
    envelope = DataWebhookEnvelope.from_raw_bytes(
        trace_id=trace_id,
        correlation_id=correlation_id,
        endpoint_slug=endpoint.endpoint_slug,
        event_name=event_name,
        connection_id=entity.connection_id,
        entity_id=entity.id,
        canonical_entity_type=entity.canonical_entity_type,
        external_dedup_key=external_dedup_key,
        payload_sha256=payload_sha256,
        raw_body=inline_raw,
        bronze_uri=bronze_uri,
        payload_bytes=len(raw_body),
        received_at_utc=now,
        headers=_safe_ingress_headers(headers),
        records_count=len(records),
        partition_key=partition_key,
        tenant_id=tenant_id,
        app_slug=app_slug,
    )
    enqueue_res = await data_webhook_ingress.enqueue_data_webhook(envelope)
    if enqueue_res.is_err:
        return Result.fail(enqueue_res.unwrap_err())
    receipt = enqueue_res.unwrap()

    return Result.ok(
        IngressAcceptedDto(
            raw_event_id=receipt.raw_event_id,
            trace_id=trace_id,
            correlation_id=correlation_id,
            endpoint_slug=endpoint.endpoint_slug,
            event_name=event_name,
            payload_semantic=PayloadSemantic.DATA,
            dispatch_mode=WebhookDispatchMode.SYNC_ENTITY,
            target_ref=entity.id,
            sync_run_id=receipt.sync_run_id,
            workflow_id=None,
            records_accepted=len(records),
        )
    )

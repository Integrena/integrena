"""SRP payload loader and DATA webhook envelope builder for Kafka raw-event replay."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime

from audit.stream_archive.ports import TieredPayloadReaderPort
from connections import ConnectionRepositoryPort, SyncMode
from pubsub import (
    KAFKA_PARENT_TRACE_ID_HEADER,
    KAFKA_REPLAY_ID_HEADER,
)
from replay import RawEventReplayRequest, merge_json_override
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
)
from storage import ObjectStoragePort, StorageLayer
from webhooks import (
    INLINE_WEBHOOK_KAFKA_MAX_BYTES,
    DataWebhookEnvelope,
    PayloadSemantic,
    WebhookEndpointRepositoryPort,
    extract_webhook_partition_key,
)


def decode_json_object(raw_bytes: bytes, *, source_label: str) -> Result[JsonDict, DomainError]:
    """Decode UTF-8 bytes strictly into a JSON object dict."""
    try:
        decoded: object = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return Result.fail(
            ValidationError(
                code="RAW_EVENT_JSON_INVALID",
                message=f"Payload '{source_label}' is not valid UTF-8 JSON: {exc}",
            )
        )
    if not isinstance(decoded, dict):
        return Result.fail(
            ValidationError(
                code="RAW_EVENT_JSON_INVALID",
                message=f"Payload '{source_label}' must decode to a JSON object.",
            )
        )
    return Result.ok(decoded)


async def load_raw_event_payload(
    request: RawEventReplayRequest,
    *,
    object_storage: ObjectStoragePort | None,
    tiered_payload_reader: TieredPayloadReaderPort | None = None,
) -> Result[tuple[bytes, JsonDict | None], DomainError]:
    """Load inline JSON, tiered hot Kafka / cold .igb bytes, or S3 Bronze bytes + override."""
    if request.request_payload_json is not None:
        merged = merge_json_override(request.request_payload_json, request.payload_override)
        raw = json.dumps(merged, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return Result.ok((raw, merged))
    has_cold = bool(request.bronze_uri and request.bronze_uri.strip())
    has_hot = bool(request.payload_hot_ref and request.payload_hot_ref.strip())
    if not has_cold and not has_hot:
        return Result.fail(
            NotFoundError(
                code="RAW_EVENT_ARTIFACT_MISSING",
                message=(
                    f"RawEventAudit '{request.raw_event_id}' has neither inline JSON, "
                    "payload_hot_ref, nor a bronze_uri artifact."
                ),
                remediation_hint="Verify Kafka audit buffer or Bronze retention before replaying.",
            )
        )
    if tiered_payload_reader is not None:
        tiered_res = await tiered_payload_reader.read_inbound_payload(
            inline_json=None,
            bronze_uri=request.bronze_uri.strip() if request.bronze_uri else None,
            bronze_byte_offset=request.bronze_byte_offset,
            bronze_byte_length=request.bronze_byte_length,
            bronze_codec=request.bronze_codec,
            bronze_frame_sha256=request.bronze_frame_sha256,
            payload_hot_ref=request.payload_hot_ref.strip() if request.payload_hot_ref else None,
        )
        if tiered_res.is_err:
            return Result.fail(tiered_res.unwrap_err())
        raw_bytes = tiered_res.unwrap().payload_bytes
    else:
        if not has_cold or request.bronze_uri is None:
            return Result.fail(
                TransientError(
                    code="TIERED_READER_UNAVAILABLE",
                    message="TieredPayloadReaderPort is required to replay hot Kafka audit refs.",
                    remediation_hint="Configure TieredPayloadReaderPort on ApiRuntime.",
                )
            )
        if object_storage is None:
            return Result.fail(
                TransientError(
                    code="OBJECT_STORAGE_UNAVAILABLE",
                    message="ObjectStoragePort is required to load bronze_uri for raw replay.",
                    remediation_hint="Configure ObjectStoragePort on ApiRuntime.",
                )
            )
        blob_res = await object_storage.get_bytes(request.bronze_uri.strip())
        if blob_res.is_err:
            return Result.fail(blob_res.unwrap_err())
        raw_bytes = blob_res.unwrap()
    source_label = request.bronze_uri or request.payload_hot_ref or request.raw_event_id
    decoded_res = decode_json_object(raw_bytes, source_label=source_label)
    if decoded_res.is_err:
        return (
            Result.fail(decoded_res.unwrap_err())
            if request.payload_override
            else Result.ok((raw_bytes, None))
        )
    decoded = decoded_res.unwrap()
    if not request.payload_override:
        return Result.ok((raw_bytes, decoded))
    merged = merge_json_override(decoded, request.payload_override)
    return Result.ok(
        (json.dumps(merged, sort_keys=True, separators=(",", ":")).encode("utf-8"), merged)
    )


def _extract_webhook_records(payload: JsonDict) -> list[JsonDict]:
    raw_records = payload.get("records")
    if isinstance(raw_records, list):
        return [item for item in raw_records if isinstance(item, dict)]
    return [payload]


async def build_replayed_data_webhook_envelope(
    request: RawEventReplayRequest,
    *,
    raw_bytes: bytes,
    decoded: JsonDict | None,
    webhook_endpoint_repo: WebhookEndpointRepositoryPort | None,
    connection_repo: ConnectionRepositoryPort | None,
    object_storage: ObjectStoragePort | None,
    tenant_id: str | None,
    app_slug: str | None,
    now_utc: datetime,
) -> Result[DataWebhookEnvelope, DomainError]:
    """Resolve active DATA webhook route and build a wire-valid DataWebhookEnvelope for replay."""
    if webhook_endpoint_repo is None or connection_repo is None:
        return Result.fail(
            NotFoundError(
                code="RAW_EVENT_REPLAY_ROUTE_NOT_FOUND",
                message=(
                    f"Raw event '{request.raw_event_id}' (event_type='{request.event_type}') "
                    "is neither a direct stream topic nor backed by webhook endpoint storage."
                ),
                remediation_hint=(
                    "Configure webhook_endpoint_repo and connection_repo or use stream:<topic>."
                ),
            )
        )
    endpoint = await webhook_endpoint_repo.get_by_slug(request.source_system.strip().lower())
    if endpoint is None or not endpoint.is_active:
        return Result.fail(
            NotFoundError(
                code="RAW_EVENT_REPLAY_ROUTE_NOT_FOUND",
                message=(
                    f"No active webhook endpoint '{request.source_system}' was found to "
                    f"replay raw event '{request.raw_event_id}'."
                ),
                remediation_hint="Verify the webhook endpoint slug is active before replaying.",
            )
        )
    event_name = None if request.event_type.strip() in ("", "*") else request.event_type.strip()
    route = endpoint.match_route(event_name)
    if route is None or route.payload_semantic is not PayloadSemantic.DATA:
        return Result.fail(
            NotFoundError(
                code="RAW_EVENT_REPLAY_ROUTE_NOT_FOUND",
                message=(
                    f"Webhook endpoint '{endpoint.endpoint_slug}' has no active DATA route "
                    f"matching event_type '{request.event_type}'."
                ),
                remediation_hint="Ensure an active DATA route exists for this event_type.",
            )
        )
    entity = await connection_repo.get_entity_by_id(route.target_ref)
    if entity is None:
        return Result.fail(
            NotFoundError(
                code="CONNECTION_ENTITY_NOT_FOUND",
                message=f"Target sync entity '{route.target_ref}' was not found.",
                remediation_hint="Verify the target_ref on this DATA webhook route.",
            )
        )
    if (
        endpoint.bound_connection_id is not None
        and entity.connection_id != endpoint.bound_connection_id
    ):
        return Result.fail(
            ConflictError(
                code="ROUTE_ENTITY_CONNECTION_MISMATCH",
                message="Target sync entity does not belong to the endpoint's bound connection.",
                remediation_hint="Repair the webhook route binding before replaying.",
            )
        )
    if not entity.is_enabled or entity.sync_mode is not SyncMode.WEBHOOK:
        return Result.fail(
            ConflictError(
                code="WEBHOOK_NOT_ENABLED",
                message=f"Entity '{entity.source_entity_name}' is not enabled for WEBHOOK sync.",
                remediation_hint="Enable WEBHOOK sync mode on the target entity.",
            )
        )

    inline_raw: bytes | None = raw_bytes
    bronze_uri: str | None = None
    if len(raw_bytes) > INLINE_WEBHOOK_KAFKA_MAX_BYTES:
        if object_storage is None:
            return Result.fail(
                TransientError(
                    code="OBJECT_STORAGE_UNAVAILABLE",
                    message="ObjectStoragePort is required to spill >512 KiB replayed webhooks.",
                    remediation_hint="Configure ObjectStoragePort on ApiRuntime.",
                )
            )
        spill_res = await object_storage.put_partitioned(
            layer=StorageLayer.BRONZE,
            stream_name=f"ingress-{endpoint.endpoint_slug}",
            batch_id=request.new_trace_id,
            data=raw_bytes,
            extension="json",
            content_type="application/json",
            partition_date_utc=now_utc,
        )
        if spill_res.is_err:
            return Result.fail(spill_res.unwrap_err())
        bronze_uri = spill_res.unwrap()
        inline_raw = None

    records = _extract_webhook_records(decoded) if decoded is not None else []
    partition_key = extract_webhook_partition_key(
        connection_id=entity.connection_id,
        entity_id=entity.id,
        records=records,
        tenant_id=tenant_id,
    )
    diag_headers: list[tuple[str, str]] = [(KAFKA_PARENT_TRACE_ID_HEADER, request.parent_trace_id)]
    if request.replay_id:
        diag_headers.append((KAFKA_REPLAY_ID_HEADER, request.replay_id))
    return Result.ok(
        DataWebhookEnvelope.from_raw_bytes(
            trace_id=request.new_trace_id,
            correlation_id=request.correlation_id or request.new_trace_id,
            endpoint_slug=endpoint.endpoint_slug,
            event_name=event_name,
            connection_id=entity.connection_id,
            entity_id=entity.id,
            canonical_entity_type=entity.canonical_entity_type,
            external_dedup_key=None,
            payload_sha256=hashlib.sha256(raw_bytes).hexdigest(),
            raw_body=inline_raw,
            bronze_uri=bronze_uri,
            payload_bytes=len(raw_bytes),
            received_at_utc=now_utc,
            headers=tuple(diag_headers),
            records_count=max(1, len(records)),
            partition_key=partition_key,
            tenant_id=tenant_id,
            app_slug=app_slug,
        )
    )


__all__ = ["build_replayed_data_webhook_envelope", "decode_json_object", "load_raw_event_payload"]

"""Low-latency Outage Management System (OMS) HTTP publisher with Two-Phase Ledger."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence

import structlog

from connections import ResolvedConnectionAuth
from connectors.apps.oms.client import OMS_INCIDENTS_PATH
from connectors.runtime.outbound import OutageAlertReceipt, to_delivery_failure
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from energy.domain.models import (
    EnergyEntity,
    MeterEvent,
    MeterEventCategory,
)
from energy.use_cases.outage_detection.ports import OMS_TARGET_SYSTEM
from http_client import HttpClientPort, OAuth2TokenManagerPort
from http_client.response_parsing import (
    build_http_status_failure,
    extract_ack_id,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
    validate_endpoint_url_format,
    validate_reserved_headers,
)
from seedwork import DomainError, JsonDict, JsonValue, Result, ValidationError

logger = structlog.get_logger(__name__)

_OMS_RESERVED_EXTRA_HEADERS: frozenset[str] = frozenset(
    {
        "proxy-authorization",
        "content-type",
        "idempotency-key",
        "host",
        "content-length",
        "transfer-encoding",
    }
)


def resolve_oms_outages_endpoint(base_or_full_url: str) -> str:
    """Resolve an OMS connection base URL (e.g. ``http://host/oms/core``) to its ingest endpoint."""
    cleaned = validate_endpoint_url_format(base_or_full_url, field_name="endpoint_url").rstrip("/")
    if cleaned.endswith(OMS_INCIDENTS_PATH):
        return cleaned
    return f"{cleaned}{OMS_INCIDENTS_PATH}"


def validate_oms_outages_batch(outages: Sequence[MeterEvent]) -> DomainError | None:
    if not outages:
        return ValidationError(
            code="EMPTY_OUTAGE_BATCH",
            message="Cannot publish an empty outage tuple to OMS.",
            remediation_hint="Provide at least one MeterEvent.",
        )
    non_outage = next(
        (o for o in outages if o.event_category is not MeterEventCategory.OUTAGE),
        None,
    )
    if non_outage is not None:
        return ValidationError(
            code="NON_OUTAGE_METER_EVENT",
            message=(
                f"Refusing to publish non-outage MeterEvent '{non_outage.id}' "
                f"(category={non_outage.event_category.value}) to OMS outages endpoint."
            ),
            remediation_hint="Filter events to MeterEventCategory.OUTAGE before publishing to OMS.",
        )
    return None


class OmsHttpPublisher:
    """Publishes real-time single-meter or feeder-grouped outage alerts to utility OMS/ADMS."""

    def __init__(
        self,
        *,
        endpoint_url: str,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        extra_headers: Mapping[str, str] | None = None,
        resolved_auth: ResolvedConnectionAuth | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
    ) -> None:
        self._endpoint_url = validate_endpoint_url_format(endpoint_url, field_name="endpoint_url")
        self._http = http_client
        self._delivery = delivery_executor
        validated_extra: dict[str, str] = {}
        if extra_headers:
            header_err = validate_reserved_headers(
                extra_headers.items(),
                reserved_names=_OMS_RESERVED_EXTRA_HEADERS,
            )
            if header_err is not None:
                raise ValueError(header_err.message)
            validated_extra = dict(extra_headers)
        self._extra_headers = validated_extra
        self._resolved_auth = resolved_auth
        self._oauth2_tokens = oauth2_token_manager

    @property
    def target_system(self) -> str:
        return OMS_TARGET_SYSTEM

    async def publish_outages(
        self,
        outages: tuple[MeterEvent, ...],
        *,
        idempotency_key: str,
        trace_id: str | None = None,
        correlation_id: str | None = None,
        cluster_ref_id: str | None = None,
    ) -> Result[OutageAlertReceipt, DomainError]:
        validation_err = validate_oms_outages_batch(outages)
        if validation_err is not None:
            return Result.fail(validation_err)
        if len(outages) == 1:
            entity_type = EnergyEntity.METER_EVENT.value
            entity_id = outages[0].id.strip()[:128]
        else:
            entity_type = EnergyEntity.METER_EVENT_CLUSTER.value
            cleaned_cluster = cluster_ref_id.strip() if cluster_ref_id else ""
            if cleaned_cluster:
                entity_id = cleaned_cluster[:128]
            else:
                member_digest = hashlib.sha256(
                    ",".join(sorted(o.id for o in outages)).encode("utf-8")
                ).hexdigest()[:12]
                first_feeder = outages[0].feeder_id.strip() if outages[0].feeder_id else ""
                prefix = (first_feeder or outages[0].id.strip())[:96]
                entity_id = f"cluster:{prefix}:{len(outages)}:{member_digest}"[:128]

        events_list: list[JsonValue] = [
            {
                "outageId": o.id,
                "externalOutageId": o.external_event_id,
                "meterSerial": o.meter_serial,
                "eventCategory": o.event_category.value,
                "eventTypeCode": o.event_type_code,
                "servicePointId": o.service_point_id,
                "transformerId": o.transformer_id,
                "feederId": o.feeder_id,
                "hesVendor": o.hes_vendor,
                "severity": o.severity.value,
                "status": o.status.value,
                "detectedAtUtc": o.detected_at_utc.isoformat(),
            }
            for o in outages
        ]
        # Exclude volatile correlationId from the idempotency-hashed body; send it via X-Correlation-Id header.
        payload: JsonDict = {
            "clusterRefId": entity_id if len(outages) > 1 else None,
            "count": len(outages),
            "outages": events_list,
        }
        payload_bytes = json.dumps(payload, sort_keys=True).encode("utf-8")
        headers: dict[str, str] = {
            **self._extra_headers,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": idempotency_key,
        }
        outbound_correlation_id = correlation_id or trace_id
        if outbound_correlation_id:
            headers["X-Correlation-Id"] = outbound_correlation_id

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            active_headers = dict(headers)
            resp_res = await self._http.request(
                "POST",
                self._endpoint_url,
                headers=active_headers,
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
            if (
                snap.status_code == 401
                and self._resolved_auth is not None
                and self._resolved_auth.oauth2_config is not None
                and self._resolved_auth.access_token is not None
                and self._oauth2_tokens is not None
            ):
                rot_res = await self._oauth2_tokens.refresh_if_unchanged(
                    self._resolved_auth.oauth2_config,
                    stale_access_token=self._resolved_auth.access_token,
                )
                if rot_res.is_err:
                    rot_err = rot_res.unwrap_err()
                    logger.error(
                        "oms_oauth2_token_rotation_failed",
                        connection_id=self._resolved_auth.oauth2_config.connection_id,
                        error_code=rot_err.code,
                        error=rot_err.message,
                    )
                    return Result.fail(
                        DeliveryTransportFailure(
                            error=rot_err,
                            is_retryable=is_retryable_transport_error(rot_err),
                        )
                    )
                rotated = rot_res.unwrap()
                new_auth_header = f"{rotated.token_type} {rotated.access_token}"
                active_headers["Authorization"] = new_auth_header
                self._extra_headers["Authorization"] = new_auth_header
                self._resolved_auth = ResolvedConnectionAuth(
                    headers={**self._resolved_auth.headers, "Authorization": new_auth_header},
                    oauth2_config=self._resolved_auth.oauth2_config,
                    access_token=rotated.access_token,
                )
                retry_res = await self._http.request(
                    "POST",
                    self._endpoint_url,
                    headers=active_headers,
                    content=payload_bytes,
                )
                if retry_res.is_err:
                    err = retry_res.unwrap_err()
                    return Result.fail(
                        DeliveryTransportFailure(
                            error=err,
                            is_retryable=is_retryable_transport_error(err),
                        )
                    )
                snap = retry_res.unwrap()
            resp_json = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                return Result.fail(
                    to_delivery_failure(
                        build_http_status_failure(
                            error_code_prefix="OMS",
                            target_label="OMS",
                            snapshot=snap,
                            resp_json=resp_json,
                        )
                    )
                )
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=snap.status_code,
                    external_ack_id=extract_ack_id(resp_json, fallback=f"oms:{entity_id}"),
                    response_payload_json=resp_json,
                )
            )

        receipt_res = await self._delivery.execute(
            DeliveryExecutionRequest(
                idempotency_key=idempotency_key,
                target_system=self.target_system,
                transport=DeliveryTransport.REST,
                entity_type=entity_type,
                entity_id=entity_id,
                contains_pii=False,
                trace_id=trace_id,
                correlation_id=correlation_id,
                record_count=len(outages),
                payload_bytes=payload_bytes,
                request_payload_json=payload,
            ),
            _send,
        )
        if receipt_res.is_err:
            return Result.fail(receipt_res.unwrap_err())
        receipt = receipt_res.unwrap()
        return Result.ok(
            OutageAlertReceipt(
                delivery_ledger_id=receipt.delivery_ledger_id,
                idempotency_key=receipt.idempotency_key,
                target_system=self.target_system,
                published_count=len(outages),
                external_ack_id=receipt.external_ack_id,
                was_idempotent_replay=receipt.was_idempotent_replay,
            )
        )


__all__ = [
    "OmsHttpPublisher",
    "resolve_oms_outages_endpoint",
    "validate_oms_outages_batch",
]

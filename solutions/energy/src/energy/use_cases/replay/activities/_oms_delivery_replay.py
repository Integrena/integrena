"""Egress replay handler for Flow #4 OMS outage incident deliveries."""

from __future__ import annotations

import hashlib
import json

from temporalio import activity

from connections import (
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSecretLookupPort,
    ConnectionStatus,
    resolve_connection_auth,
)
from connectors.runtime.outbound import to_delivery_failure
from connectors.runtime.webhook_push import resolve_webhook_connection_endpoint
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryLedgerEntry,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
    IdempotencyPayloadMismatchError,
)
from energy.domain.catalog import (
    ENERGY_OMS_DEFAULT_VENDOR,
    ENERGY_OMS_INCIDENTS_PATH,
    ENERGY_OMS_PATH_CONFIG_KEY,
    ENERGY_OMS_VENDOR_PATHS,
)
from energy.domain.models import EnergyConnectionCategory, EnergyEntity
from energy.mappers.oms import OMS_PAYLOAD_MAPPERS
from energy.use_cases.replay.contracts import (
    ReplayWorkflowInput,
    ReplayWorkflowOutcomeDto,
)
from http_client import HttpClientPort, OAuth2TokenManagerPort
from http_client.response_parsing import (
    build_http_status_failure,
    extract_ack_id,
    is_retryable_transport_error,
    is_success_http_status,
    try_parse_json_dict,
)
from replay import REPLAY_ID_PREFIX, merge_json_override
from seedwork import ReplayKind, Result, generate_id
from storage import ObjectStoragePort
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error


class OmsEgressReplayHandler:
    """Re-drives failed/retrying OMS outage deliveries via the active OMS connection."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        http_client: HttpClientPort | None,
        delivery_executor: DeliveryExecutorPort | None,
        object_storage: ObjectStoragePort,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = False,
    ) -> None:
        self._connections = connection_repo
        self._http = http_client
        self._delivery = delivery_executor
        self._storage = object_storage
        self._secrets = secret_provider
        self._oauth2 = oauth2_token_manager
        self._mtls = mtls_configured

    @property
    def handler_name(self) -> str:
        return "oms"

    def can_handle(self, entry: DeliveryLedgerEntry) -> bool:
        return entry.target_system.strip().lower() in OMS_PAYLOAD_MAPPERS

    async def replay_entry(
        self, entry: DeliveryLedgerEntry, cmd: ReplayWorkflowInput
    ) -> ReplayWorkflowOutcomeDto:
        http_client = self._http
        delivery = self._delivery
        if self._connections is None or http_client is None or delivery is None:
            raise_temporal_non_retryable_error(
                code="OMS_REPLAY_UNCONFIGURED",
                message="OMS replay requires connection_repo, http_client, and delivery_executor.",
            )
        if activity.in_activity():
            activity.heartbeat(f"delivery_replay:oms:{entry.id}")

        connections = await self._connections.list_connections()
        active_oms_list = [
            c
            for c in connections
            if c.category == EnergyConnectionCategory.OMS
            and c.status is ConnectionStatus.ACTIVE
            and c.protocol is ConnectionProtocol.REST
        ]
        if not active_oms_list:
            raise_temporal_non_retryable_error(
                code="OMS_CONNECTION_NOT_CONFIGURED",
                message="No active REST OMS connection is configured for outage delivery replay.",
            )
        if len(active_oms_list) > 1:
            raise_temporal_non_retryable_error(
                code="OMS_CONNECTION_AMBIGUOUS",
                message=(
                    f"Multiple ({len(active_oms_list)}) active REST OMS connections are configured; "
                    "expected exactly one active OMS endpoint."
                ),
            )
        oms_conn = active_oms_list[0]

        auth_res = await resolve_connection_auth(
            connection_id=oms_conn.id,
            auth_type=oms_conn.auth_type,
            secret_ref=oms_conn.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2,
            mtls_configured=self._mtls,
        )
        if auth_res.is_err:
            raise_temporal_for_domain_error(auth_res.unwrap_err())
        resolved_auth = auth_res.unwrap()

        artifact_uri = cmd.artifact_uri or entry.outbound_payload_uri
        if artifact_uri and not cmd.payload_override:
            blob_res = await self._storage.get_bytes(artifact_uri)
            if blob_res.is_err:
                raise_temporal_for_domain_error(blob_res.unwrap_err())
            payload_bytes = blob_res.unwrap()
            payload_json = try_parse_json_dict(payload_bytes)
        else:
            payload_json = merge_json_override(entry.request_payload_json, cmd.payload_override)
            payload_bytes = json.dumps(payload_json, sort_keys=True, separators=(",", ":")).encode(
                "utf-8"
            )

        payload_sha = hashlib.sha256(payload_bytes).hexdigest()
        replay_suffix = cmd.trace_id or generate_id(REPLAY_ID_PREFIX)
        reuse_key = payload_sha == entry.payload_sha256 and not cmd.payload_override
        idem_key = (
            entry.idempotency_key
            if reuse_key
            else f"{entry.idempotency_key}:replay:{replay_suffix}"[:256]
        )

        target_url = resolve_webhook_connection_endpoint(
            oms_conn,
            default_path=ENERGY_OMS_INCIDENTS_PATH,
            path_config_key=ENERGY_OMS_PATH_CONFIG_KEY,
            vendor_paths=ENERGY_OMS_VENDOR_PATHS,
        )
        target_system = oms_conn.vendor.strip().lower() or ENERGY_OMS_DEFAULT_VENDOR
        effective_corr = cmd.correlation_id or entry.correlation_id or cmd.trace_id
        headers: dict[str, str] = {
            **resolved_auth.headers,
            "Content-Type": "application/json",
            "Idempotency-Key": idem_key,
        }
        if effective_corr:
            headers["X-Correlation-Id"] = effective_corr

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            http_res = await http_client.request(
                "POST", target_url, content=payload_bytes, headers=headers
            )
            if http_res.is_err:
                err = http_res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=is_retryable_transport_error(err),
                    )
                )
            snap = http_res.unwrap()
            parsed = try_parse_json_dict(snap.body_bytes)
            if not is_success_http_status(snap.status_code):
                return Result.fail(
                    to_delivery_failure(
                        build_http_status_failure(
                            error_code_prefix="OMS",
                            target_label="OMS",
                            snapshot=snap,
                            resp_json=parsed,
                        )
                    )
                )
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=snap.status_code,
                    external_ack_id=extract_ack_id(parsed, fallback=f"oms:{entry.id}"),
                    response_payload_json=parsed,
                )
            )

        def _build_req(key: str) -> DeliveryExecutionRequest:
            return DeliveryExecutionRequest(
                idempotency_key=key,
                target_system=target_system,
                transport=DeliveryTransport.REST,
                record_count=max(1, entry.record_count),
                payload_bytes=payload_bytes,
                entity_type=entry.entity_type or EnergyEntity.METER_EVENT.value,
                entity_id=entry.entity_id,
                contains_pii=entry.contains_pii,
                trace_id=cmd.trace_id,
                correlation_id=effective_corr,
                request_payload_json=payload_json,
            )

        exec_res = await delivery.execute(_build_req(idem_key), _send)
        if exec_res.is_err and isinstance(exec_res.unwrap_err(), IdempotencyPayloadMismatchError):
            fallback_key = f"{entry.idempotency_key}:replay:{replay_suffix}"[:256]
            headers["Idempotency-Key"] = fallback_key
            exec_res = await delivery.execute(_build_req(fallback_key), _send)
        if exec_res.is_err:
            raise_temporal_for_domain_error(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        return ReplayWorkflowOutcomeDto(
            replay_kind=ReplayKind.DELIVERY_REPLAY.value,
            target_id=cmd.target_id,
            status="COMPLETED",
            detail=(
                f"Re-delivered OMS outage alert '{entry.id}' "
                f"(ledger={receipt.delivery_ledger_id}, ack={receipt.external_ack_id or 'none'})"
            ),
            delivery_ledger_id=receipt.delivery_ledger_id,
            external_ack_id=receipt.external_ack_id,
            promoted_row_count=entry.record_count,
        )


__all__ = ["OmsEgressReplayHandler"]

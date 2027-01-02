"""COMMAND route dispatcher (START_WORKFLOW + SIGNAL_WORKFLOW / plugin callback correlation)."""

from __future__ import annotations

import hashlib
from datetime import datetime

import structlog

from api.application.webhooks._shared import (
    extract_dotted_value,
    mark_raw_event_failed,
    record_raw_event_response,
)
from api.application.webhooks.responses import IngressAcceptedDto
from audit import RawEventAudit, RawEventAuditRepositoryPort
from connections import ConnectionRepositoryPort
from http_api import CommandCorrelationResolverPort, IngressTemporalDispatcherPort
from seedwork import (
    DomainError,
    JsonDict,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
    generate_id,
)
from strace import TRACE_EVENT_ID_PREFIX, TraceEvent, TraceEventType, TraceRepositoryPort
from webhooks import PayloadSemantic, WebhookDispatchMode, WebhookEndpoint, WebhookEventRoute

logger = structlog.get_logger(__name__)


async def dispatch_command_route(
    *,
    raw_event_repo: RawEventAuditRepositoryPort | None,
    trace_repo: TraceRepositoryPort | None = None,
    connection_repo: ConnectionRepositoryPort | None,
    ingress_dispatcher: IngressTemporalDispatcherPort | None,
    command_correlation_resolver: CommandCorrelationResolverPort | None,
    allowed_command_workflows: frozenset[str],
    endpoint: WebhookEndpoint,
    route: WebhookEventRoute,
    parsed_dict: JsonDict | None,
    saved_raw: RawEventAudit,
    trace_id: str,
    correlation_id: str | None,
    event_name: str | None,
    payload_digest: str,
    now: datetime,
) -> Result[IngressAcceptedDto, DomainError]:
    """Dispatch verified COMMAND webhooks to allowlisted workflows or correlated signals."""
    if ingress_dispatcher is None:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=503,
            reason_code="COMMAND_DISPATCHER_UNAVAILABLE",
            now=now,
        )
        return Result.fail(
            TransientError(
                code="COMMAND_DISPATCHER_UNAVAILABLE",
                message="IngressTemporalDispatcherPort is not wired for COMMAND routes.",
                remediation_hint="Wire ingress_dispatcher on ApiRuntime.",
            )
        )

    if route.dispatch_mode is WebhookDispatchMode.START_WORKFLOW:
        if route.target_ref.strip() not in allowed_command_workflows:
            await mark_raw_event_failed(
                raw_event_repo,
                saved_raw,
                http_status_code=422,
                reason_code="WORKFLOW_NOT_WEBHOOK_TRIGGERABLE",
                now=now,
            )
            return Result.fail(
                ValidationError(
                    code="WORKFLOW_NOT_WEBHOOK_TRIGGERABLE",
                    message=f"Workflow '{route.target_ref}' is not allowlisted for webhook dispatch.",
                    remediation_hint="Target an allowlisted business command workflow.",
                )
            )
        ext_batch_id = extract_dotted_value(
            parsed_dict, "external_batch_id"
        ) or extract_dotted_value(parsed_dict, "batch_id")
        batch_scope_key = ext_batch_id if ext_batch_id else payload_digest
        scoped_hash = hashlib.sha256(f"{route.id}:{batch_scope_key}".encode()).hexdigest()[:32]
        wf_id = f"cmd:{endpoint.endpoint_slug}:{scoped_hash}"
        claim_check_payload: JsonDict = {
            "raw_event_id": saved_raw.id,
            "trace_id": trace_id,
            "correlation_id": correlation_id,
            "endpoint_slug": endpoint.endpoint_slug,
            "event_name": event_name or route.event_pattern,
            "bronze_uri": saved_raw.bronze_uri,
        }
        if endpoint.bound_connection_id is not None:
            claim_check_payload["connection_id"] = endpoint.bound_connection_id
        extracted_policy_key = extract_dotted_value(parsed_dict, "policy_key")
        if extracted_policy_key:
            claim_check_payload["policy_key"] = extracted_policy_key
        start_res = await ingress_dispatcher.start_command_workflow(
            workflow_type=route.target_ref,
            workflow_id=wf_id,
            payload=claim_check_payload,
        )
        if start_res.is_err:
            start_err = start_res.unwrap_err()
            await mark_raw_event_failed(
                raw_event_repo,
                saved_raw,
                http_status_code=503,
                reason_code=start_err.code,
                now=now,
            )
            return Result.fail(start_err)
        started_wf_id = start_res.unwrap()
        if trace_repo is not None:
            trace_res = await trace_repo.save_trace_event(
                TraceEvent(
                    id=generate_id(TRACE_EVENT_ID_PREFIX),
                    trace_id=trace_id,
                    correlation_id=started_wf_id,
                    event_type=TraceEventType.STARTED.value,
                    actor=endpoint.endpoint_slug,
                    created_at=now,
                    metadata={
                        "workflow_id": started_wf_id,
                        "workflow_type": route.target_ref,
                        "raw_event_id": saved_raw.id,
                    },
                )
            )
            if trace_res.is_err:
                trace_err = trace_res.unwrap_err()
                logger.error(
                    "ingress_command_trace_link_save_failed",
                    workflow_id=started_wf_id,
                    trace_id=trace_id,
                    error_code=trace_err.code,
                    error_message=trace_err.message,
                )
        ack_payload: JsonDict = {
            "raw_event_id": saved_raw.id,
            "trace_id": trace_id,
            "correlation_id": correlation_id,
            "endpoint_slug": endpoint.endpoint_slug,
            "event_name": event_name,
            "payload_semantic": PayloadSemantic.COMMAND.value,
            "dispatch_mode": WebhookDispatchMode.START_WORKFLOW.value,
            "target_ref": route.target_ref,
            "workflow_id": started_wf_id,
            "records_accepted": 1,
        }
        await record_raw_event_response(
            raw_event_repo,
            saved_raw,
            http_status_code=202,
            response_payload_json=ack_payload,
        )
        return Result.ok(
            IngressAcceptedDto(
                raw_event_id=saved_raw.id,
                trace_id=trace_id,
                correlation_id=correlation_id,
                endpoint_slug=endpoint.endpoint_slug,
                event_name=event_name,
                payload_semantic=PayloadSemantic.COMMAND,
                dispatch_mode=WebhookDispatchMode.START_WORKFLOW,
                target_ref=route.target_ref,
                workflow_id=started_wf_id,
                records_accepted=1,
            )
        )

    if route.dispatch_mode is not WebhookDispatchMode.SIGNAL_WORKFLOW:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=422,
            reason_code="INVALID_COMMAND_ROUTE_DISPATCH",
            now=now,
        )
        return Result.fail(
            ValidationError(
                code="INVALID_COMMAND_ROUTE_DISPATCH",
                message=(
                    f"Dispatch mode '{route.dispatch_mode.value}' is not supported for COMMAND "
                    f"route '{route.id}'."
                ),
                remediation_hint="Use START_WORKFLOW or SIGNAL_WORKFLOW for COMMAND routes.",
            )
        )

    corr_value = extract_dotted_value(parsed_dict, route.correlation_key_path)
    if corr_value is None:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=422,
            reason_code="MISSING_SIGNAL_CORRELATION_KEY",
            now=now,
        )
        return Result.fail(
            ValidationError(
                code="MISSING_SIGNAL_CORRELATION_KEY",
                message=(
                    f"Payload is missing required correlation_key_path "
                    f"'{route.correlation_key_path}'."
                ),
                remediation_hint="Include the configured correlation field in the callback JSON body.",
            )
        )

    if command_correlation_resolver is None:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=503,
            reason_code="COMMAND_CORRELATION_UNAVAILABLE",
            now=now,
        )
        return Result.fail(
            TransientError(
                code="COMMAND_CORRELATION_UNAVAILABLE",
                message="CommandCorrelationResolverPort is not wired for SIGNAL_WORKFLOW routes.",
                remediation_hint=(
                    "Enable a vertical API plugin supplying command_correlation_resolver."
                ),
            )
        )

    bound_vendor: str | None = None
    if endpoint.bound_connection_id is not None and connection_repo is not None:
        bound_conn = await connection_repo.get_by_id(endpoint.bound_connection_id)
        if bound_conn is not None and bound_conn.vendor.strip():
            bound_vendor = bound_conn.vendor.strip().lower()

    resolved_target = await command_correlation_resolver.resolve_signal_targets(
        endpoint_slug=endpoint.endpoint_slug,
        bound_connection_id=endpoint.bound_connection_id,
        bound_vendor=bound_vendor,
        signal_name=route.target_ref,
        correlation_value=corr_value,
    )
    target_workflows = resolved_target.workflow_ids
    matched_command_id = resolved_target.matched_command_id

    if not target_workflows and matched_command_id is None:
        await mark_raw_event_failed(
            raw_event_repo,
            saved_raw,
            http_status_code=404,
            reason_code="SIGNAL_TARGET_NOT_FOUND",
            now=now,
        )
        return Result.fail(
            NotFoundError(
                code="SIGNAL_TARGET_NOT_FOUND",
                message=(
                    f"No active command or workflow matched correlation key '{corr_value}' "
                    f"for endpoint '{endpoint.endpoint_slug}'."
                ),
                remediation_hint="Verify the response correlation key matches a dispatched command or account.",
            )
        )

    signal_payload: JsonDict = {
        "raw_event_id": saved_raw.id,
        "trace_id": trace_id,
        "correlation_id": correlation_id,
        "correlation_key": corr_value,
        "endpoint_slug": endpoint.endpoint_slug,
        "event_name": event_name or route.event_pattern,
    }
    if saved_raw.bronze_uri is not None:
        signal_payload["bronze_uri"] = saved_raw.bronze_uri

    delivered_any = False
    first_wf_id: str | None = target_workflows[0] if target_workflows else None
    for wf_id in target_workflows:
        sig_res = await ingress_dispatcher.signal_command_workflow(
            workflow_id=wf_id,
            signal_name=route.target_ref,
            payload=signal_payload,
        )
        if sig_res.is_err:
            sig_err = sig_res.unwrap_err()
            await mark_raw_event_failed(
                raw_event_repo,
                saved_raw,
                http_status_code=503,
                reason_code=sig_err.code,
                now=now,
            )
            return Result.fail(sig_err)
        if sig_res.unwrap():
            delivered_any = True

    late_recorded = False
    if (
        not delivered_any
        and matched_command_id is not None
        and command_correlation_resolver is not None
    ):
        late_res = await command_correlation_resolver.record_late_response(
            matched_command_id=matched_command_id,
            raw_event_id=saved_raw.id,
            correlation_id=correlation_id or trace_id,
            received_at_utc=saved_raw.received_at_utc,
            bronze_uri=saved_raw.bronze_uri,
            parsed_payload=parsed_dict,
        )
        if late_res.is_err:
            late_err = late_res.unwrap_err()
            await mark_raw_event_failed(
                raw_event_repo,
                saved_raw,
                http_status_code=503,
                reason_code=late_err.code,
                now=now,
            )
            return Result.fail(late_err)
        late_recorded = late_res.unwrap()

    signal_ack_payload: JsonDict = {
        "raw_event_id": saved_raw.id,
        "trace_id": trace_id,
        "correlation_id": correlation_id,
        "endpoint_slug": endpoint.endpoint_slug,
        "event_name": event_name,
        "payload_semantic": PayloadSemantic.COMMAND.value,
        "dispatch_mode": WebhookDispatchMode.SIGNAL_WORKFLOW.value,
        "target_ref": route.target_ref,
        "workflow_id": first_wf_id,
        "records_accepted": 1,
        "late_response_recorded": late_recorded,
    }
    await record_raw_event_response(
        raw_event_repo,
        saved_raw,
        http_status_code=202,
        response_payload_json=signal_ack_payload,
    )
    return Result.ok(
        IngressAcceptedDto(
            raw_event_id=saved_raw.id,
            trace_id=trace_id,
            correlation_id=correlation_id,
            endpoint_slug=endpoint.endpoint_slug,
            event_name=event_name,
            payload_semantic=PayloadSemantic.COMMAND,
            dispatch_mode=WebhookDispatchMode.SIGNAL_WORKFLOW,
            target_ref=route.target_ref,
            workflow_id=first_wf_id,
            records_accepted=1,
            late_response_recorded=late_recorded,
        )
    )

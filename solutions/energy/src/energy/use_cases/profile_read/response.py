"""Step 2 (HES -> MDM) inbound Profile Read response processing & SLA expiry settlement."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime

from connections import JsonBatchMessage
from connectors.runtime.result_delivery import resolve_kafka_target
from correlation import WorkflowLink, WorkflowLinkStatus, parse_scoped_correlation_key
from delivery_ledger import DeliveryTransport
from energy.domain.catalog import (
    PROFILE_READ_INBOUND_HANDLER_KEY,
    resolve_profile_read_response_workflow_name,
)
from energy.domain.models import (
    DEFAULT_PROFILE_READ_POLICY_KEY,
    EnergyEntity,
    HesProfilePayloadMapperPort,
    MeterAssetRepositoryPort,
    ObisCatalogRepositoryPort,
    ProfileReadBatch,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadCommandTerminalUpdate,
    ProfileReadErrorCode,
    ProfileReadRepositoryPort,
)
from energy.domain.policies.profile_read import resolve_profile_read_policy
from energy.mappers.mdms_profile_kafka.response_normalizer import (
    extract_profile_correlation_pair,
    extract_profile_payload_fields,
    normalize_profile_response_to_mdms,
)
from energy.use_cases.profile_read.dispatch import (
    DEFAULT_MDM_TARGET_SYSTEM,
    EVENT_TYPE_PREFIX,
    MDM_KAFKA_CATEGORIES,
    load_diagnostic_sentinels,
    publish_terminal_profile_outcome,
)
from energy.use_cases.profile_read.workflow import (
    ProcessProfileReadResponseInput,
    ProcessProfileReadResponseOutcomeDto,
    ProfileReadInboundOutcome,
)
from ingress import (
    InboundBindingConfig,
    InboundClaimCheckInput,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
    InboundTransport,
    OutboundEmission,
    execute_single_claim_check_outcome,
)
from runtime.worker import RuntimeContext
from seedwork import JsonDict
from strace import TraceRecordLink
from temporal.errors import raise_temporal_for_domain_error


@dataclass(frozen=True, slots=True)
class _PendingEmissionSpec:
    """Pre-publish emission metadata deferred until broker ACKs are assigned."""

    idempotency_key: str
    entity_id: str
    record_count: int
    payload_bytes: bytes
    audit_json: JsonDict | None


@dataclass(frozen=True, slots=True)
class _PendingProcessedOutcome:
    """Deferred InboundOutcome fields assembled once after batch Kafka publish."""

    outcome_index: int
    workflow_type: str
    record_links: tuple[TraceRecordLink, ...]
    link_status: WorkflowLinkStatus
    request_id: str
    emissions: tuple[_PendingEmissionSpec, ...]


def extract_profile_correlation_key(message: InboundMessage) -> str | None:
    """Return ``{vendor}:{hesJobId}`` correlation key for Platform WorkflowLink binding."""
    pair = extract_profile_correlation_pair(
        message.payload, default_source_system=message.source_system
    )
    return f"{pair[0]}:{pair[1]}" if pair is not None else None


def _make_emission(
    key: str,
    target: str,
    entity_id: str,
    count: int,
    payload_bytes: bytes,
    audit_json: JsonDict | None,
    *,
    response_payload_json: JsonDict | None = None,
    external_ack_id: str | None = None,
) -> OutboundEmission:
    return OutboundEmission(
        idempotency_key=key,
        target_system=target,
        transport=DeliveryTransport.KAFKA,
        entity_type=EnergyEntity.PROFILE_READ_COMMAND.value,
        entity_id=entity_id,
        record_count=count,
        payload_bytes=payload_bytes,
        audit_json=audit_json,
        response_payload_json=response_payload_json,
        external_ack_id=external_ack_id,
    )


def _retry_all(messages: Sequence[InboundMessage], hint: str) -> tuple[InboundOutcome, ...]:
    return tuple(
        InboundOutcome(disposition=InboundDisposition.RETRYABLE_ERROR, remediation_hint=hint)
        for _ in messages
    )


async def handle_expired_profile_links(
    *,
    ctx: RuntimeContext,
    profile_repo: ProfileReadRepositoryPort,
    meter_asset_repo: MeterAssetRepositoryPort,
    expired_links: Sequence[WorkflowLink],
    now_utc: datetime,
    policy_key: str = DEFAULT_PROFILE_READ_POLICY_KEY,
    limit: int = 250,
) -> int:
    """Expire awaiting profile commands matching overdue WorkflowLinks + overdue safety sweep."""
    commands_by_id: dict[str, ProfileReadCommand] = {}
    for link in expired_links:
        parsed_key = parse_scoped_correlation_key(link.correlation_key)
        if parsed_key is None:
            continue
        vendor, hes_job_id = parsed_key
        cmd = await profile_repo.get_command_by_hes_job_id(hes_vendor=vendor, hes_job_id=hes_job_id)
        if cmd is not None and not cmd.is_terminal:
            commands_by_id[cmd.id] = cmd
    for overdue in await profile_repo.list_overdue_awaiting_commands(now_utc=now_utc, limit=limit):
        if not overdue.is_terminal:
            commands_by_id.setdefault(overdue.id, overdue)
    if not commands_by_id:
        return 0
    policy = await resolve_profile_read_policy(ctx.policy_repo, policy_key=policy_key)
    kafka_conn, _ = await resolve_kafka_target(
        ctx,
        categories=MDM_KAFKA_CATEGORIES,
        slug=policy.destination_kafka_connection_slug,
        target_label="MDMS profile Kafka",
        default_target_system=DEFAULT_MDM_TARGET_SYSTEM,
    )
    serials = tuple({c.device_id for c in commands_by_id.values()})
    assets = await meter_asset_repo.get_current_by_serials(serials) if serials else {}
    batches: dict[str, ProfileReadBatch] = {}
    touched_batches: set[str] = set()
    published = 0
    for cmd in commands_by_id.values():
        batch = batches.get(cmd.batch_id)
        if batch is None:
            loaded = await profile_repo.get_batch_by_id(cmd.batch_id)
            if loaded is None:
                continue
            batches[cmd.batch_id] = loaded
            batch = loaded
        asset = assets.get(cmd.device_id)
        tz = asset.iana_timezone if asset and asset.iana_timezone else policy.iana_timezone
        pub_res = await publish_terminal_profile_outcome(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=cmd,
            status=ProfileReadCommandStatus.EXPIRED,
            attempts_used=cmd.attempts_used,
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            bronze_uri=cmd.bronze_uri,
            hes_vendor=cmd.hes_vendor,
            hes_connection_id=cmd.hes_connection_id,
            error_code=ProfileReadErrorCode.COMMAND_EXPIRED.value,
            error_message="Async HES response was not received before hard expiryTimestamp.",
        )
        if pub_res.is_err:
            raise_temporal_for_domain_error(pub_res.unwrap_err())
        published += 1
        touched_batches.add(batch.id)
    for batch_id in touched_batches:
        fin_res = await profile_repo.finalize_batch(batch_id=batch_id, now_utc=now_utc)
        if fin_res.is_err:
            raise_temporal_for_domain_error(fin_res.unwrap_err())
    return published


async def process_inbound_profile_batch(
    messages: Sequence[InboundMessage],
    *,
    ctx: RuntimeContext,
    profile_repo: ProfileReadRepositoryPort,
    asset_repo: MeterAssetRepositoryPort,
    obis_repo: ObisCatalogRepositoryPort | None,
    payload_mappers: Mapping[str, HesProfilePayloadMapperPort],
) -> tuple[InboundOutcome, ...]:
    """Normalize inbound HES profile responses in bulk and publish to MDM Kafka."""
    if not messages:
        return ()
    now_utc = ctx.clock()
    parsed_list = [
        extract_profile_payload_fields(m.payload, default_source_system=m.source_system)
        for m in messages
    ]
    job_keys = [(p.vendor, p.hes_job_id) for p in parsed_list if p.vendor and p.hes_job_id]
    commands_by_key, batches_by_id = (
        await profile_repo.get_commands_and_batches_by_hes_job_ids(job_keys)
        if job_keys
        else ({}, {})
    )
    serials = tuple({cmd.device_id for cmd in commands_by_key.values()})
    assets_by_serial = await asset_repo.get_current_by_serials(serials) if serials else {}
    policy = await resolve_profile_read_policy(
        ctx.policy_repo, policy_key=DEFAULT_PROFILE_READ_POLICY_KEY
    )
    kafka_conn, target_system = await resolve_kafka_target(
        ctx,
        categories=MDM_KAFKA_CATEGORIES,
        slug=policy.destination_kafka_connection_slug,
        target_label="MDMS profile Kafka",
        default_target_system=DEFAULT_MDM_TARGET_SYSTEM,
    )
    sentinels = await load_diagnostic_sentinels(obis_repo)

    outcomes: list[InboundOutcome | None] = [None] * len(messages)
    outbound_kafka: list[JsonBatchMessage] = []
    pending_processed: list[_PendingProcessedOutcome] = []
    terminal_updates: list[ProfileReadCommandTerminalUpdate] = []
    touched_batches: list[str] = []

    for out_idx, (msg, parsed) in enumerate(zip(messages, parsed_list, strict=True)):
        if parsed.hes_job_id is None:
            outcomes[out_idx] = InboundOutcome(
                disposition=InboundDisposition.QUARANTINED,
                quarantine_code="MISSING_HES_JOB_ID",
                remediation_hint="Inbound HES profile payload is missing hesJobId/jobId.",
            )
            continue
        cmd = commands_by_key.get((parsed.vendor, parsed.hes_job_id))
        batch = batches_by_id.get(cmd.batch_id) if cmd is not None else None
        if cmd is None or batch is None:
            qcode = (
                ProfileReadInboundOutcome.COMMAND_NOT_FOUND.value
                if cmd is None
                else ProfileReadInboundOutcome.BATCH_NOT_FOUND.value
            )
            outcomes[out_idx] = InboundOutcome(
                disposition=InboundDisposition.QUARANTINED,
                quarantine_code=qcode,
                remediation_hint=(
                    f"No matching ProfileReadCommand/Batch for ({parsed.vendor}, {parsed.hes_job_id})."
                ),
            )
            continue

        asset = assets_by_serial.get(cmd.device_id)
        tz = asset.iana_timezone if asset and asset.iana_timezone else policy.iana_timezone
        norm = normalize_profile_response_to_mdms(
            parsed=parsed,
            batch=batch,
            command=cmd,
            iana_timezone=tz,
            policy=policy,
            sentinel_canonical_codes=sentinels,
            payload_mappers=payload_mappers,
            now_utc=now_utc,
        )
        wf_type = resolve_profile_read_response_workflow_name(batch.profile_name, batch.command_to)
        term_key = (
            f"pr:{batch.id}:{cmd.tracking_id}:replay:{msg.replay_id}"
            if msg.replay_id
            else f"pr:{batch.id}:{cmd.tracking_id}:terminal"
        )
        outbound_kafka.append(
            JsonBatchMessage(
                topic=norm.outcome_topic,
                key=cmd.device_id,
                event_type=f"{EVENT_TYPE_PREFIX}.{batch.profile_name.value.lower()}",
                payload_bytes=norm.outcome_bytes,
                correlation_id=msg.trace_id,
            )
        )
        em_specs: list[_PendingEmissionSpec] = [
            _PendingEmissionSpec(
                idempotency_key=term_key,
                entity_id=cmd.id,
                record_count=len(norm.captures),
                payload_bytes=norm.outcome_bytes,
                audit_json=norm.outcome_audit_json,
            )
        ]
        if norm.status_topic and norm.status_bytes is not None:
            outbound_kafka.append(
                JsonBatchMessage(
                    topic=norm.status_topic,
                    key=cmd.device_id,
                    event_type=f"{EVENT_TYPE_PREFIX}.command_status",
                    payload_bytes=norm.status_bytes,
                    correlation_id=msg.trace_id,
                )
            )
            em_specs.append(
                _PendingEmissionSpec(
                    idempotency_key=f"pr:{batch.id}:{cmd.tracking_id}:status",
                    entity_id=cmd.id,
                    record_count=1,
                    payload_bytes=norm.status_bytes,
                    audit_json=norm.status_audit_json,
                )
            )
        terminal_updates.append(
            ProfileReadCommandTerminalUpdate(
                command_id=cmd.id,
                status=norm.command_status,
                attempts_used=cmd.attempts_used,
                records_published=len(norm.captures),
                delivery_ledger_id=None,
                status_delivery_ledger_id=None,
                bronze_uri=cmd.bronze_uri,
                hes_vendor=parsed.vendor or cmd.hes_vendor,
                hes_connection_id=cmd.hes_connection_id,
                error_code=norm.error_code,
                error_message=norm.error_message,
            )
        )
        touched_batches.append(batch.id)
        record_links: tuple[TraceRecordLink, ...] = ()
        if batch.trace_id and batch.trace_id.strip():
            record_links = (
                TraceRecordLink.create(
                    trace_id=batch.trace_id.strip(),
                    entity_key=EnergyEntity.PROFILE_READ_COMMAND.explorer_key,
                    record_id=cmd.id,
                    display_key=cmd.tracking_id,
                    secondary_key=cmd.device_id,
                    summary=f"{batch.profile_name.value} ({parsed.vendor or cmd.hes_vendor or ''})".strip(),
                    status=norm.command_status.value,
                    delivery_status="DELIVERED",
                    created_at_utc=now_utc,
                ),
            )
        pending_processed.append(
            _PendingProcessedOutcome(
                outcome_index=out_idx,
                workflow_type=wf_type,
                record_links=record_links,
                link_status=norm.link_status,
                request_id=batch.request_id,
                emissions=tuple(em_specs),
            )
        )

    if outbound_kafka:
        pub_res = await ctx.message_publisher.publish_json_batch(
            connection=kafka_conn, messages=outbound_kafka
        )
        if pub_res.is_err:
            return _retry_all(messages, pub_res.unwrap_err().message)
        broker_msg_ids = pub_res.unwrap()
        kafka_cursor = 0
        total_kmsgs = len(outbound_kafka)
        total_acks = len(broker_msg_ids)
        for pending in pending_processed:
            built_emissions: list[OutboundEmission] = []
            for spec in pending.emissions:
                if kafka_cursor < total_kmsgs and kafka_cursor < total_acks:
                    kmsg = outbound_kafka[kafka_cursor]
                    ack_id = broker_msg_ids[kafka_cursor]
                    kafka_cursor += 1
                    built_emissions.append(
                        _make_emission(
                            spec.idempotency_key,
                            target_system,
                            spec.entity_id,
                            spec.record_count,
                            spec.payload_bytes,
                            spec.audit_json,
                            response_payload_json={
                                "transport": "KAFKA",
                                "topic": kmsg.topic,
                                "partition_key": kmsg.key,
                                "event_type": kmsg.event_type,
                                "message_id": ack_id,
                                "status": "BROKER_ACKNOWLEDGED",
                            },
                            external_ack_id=ack_id,
                        )
                    )
                else:
                    built_emissions.append(
                        _make_emission(
                            spec.idempotency_key,
                            target_system,
                            spec.entity_id,
                            spec.record_count,
                            spec.payload_bytes,
                            spec.audit_json,
                        )
                    )
            outcomes[pending.outcome_index] = InboundOutcome(
                disposition=InboundDisposition.PROCESSED,
                workflow_type_for_index=pending.workflow_type,
                emissions=tuple(built_emissions),
                record_links=pending.record_links,
                terminal_link_status=pending.link_status,
                correlation_id_for_audit=pending.request_id,
            )

    if terminal_updates:
        upd_res = await profile_repo.mark_commands_terminal_batch(
            updates=terminal_updates, now_utc=now_utc
        )
        if upd_res.is_err:
            return _retry_all(messages, upd_res.unwrap_err().message)
        fin_res = await profile_repo.finalize_batches_bulk(
            batch_ids=touched_batches, now_utc=now_utc
        )
        if fin_res.is_err:
            return _retry_all(messages, fin_res.unwrap_err().message)
    resolved_outcomes: list[InboundOutcome] = []
    for idx, out in enumerate(outcomes):
        if out is None:
            raise RuntimeError(f"Profile Read inbound outcome slot {idx} was not populated.")
        resolved_outcomes.append(out)
    return tuple(resolved_outcomes)


async def process_single_profile_inbound_response(
    payload: ProcessProfileReadResponseInput,
    *,
    ctx: RuntimeContext,
    binding: InboundBindingConfig,
) -> ProcessProfileReadResponseOutcomeDto:
    """Run one inbound claim-check envelope via Root-1 Platform Ingress."""
    req = payload.request
    claim_res = await execute_single_claim_check_outcome(
        claim=InboundClaimCheckInput(
            handler_key=PROFILE_READ_INBOUND_HANDLER_KEY,
            raw_event_id=req.raw_event_id,
            trace_id=req.trace_id,
            endpoint_slug=req.endpoint_slug,
            event_name=req.event_name,
            correlation_id=req.correlation_id,
            bronze_uri=req.bronze_uri,
            connection_id=req.connection_id,
            transport=InboundTransport.WEBHOOK.value,
        ),
        binding=binding,
        raw_event_repo=ctx.raw_event_repo,
        object_storage=ctx.object_storage,
        connection_repo=ctx.connection_repo,
        delivery_ledger_repo=ctx.delivery_ledger_repo,
        workflow_link_repo=ctx.workflow_link_repo,
        workflow_index_repo=ctx.workflow_index_repo,
        stream_audit_tap=ctx.stream_audit_tap,
        trace_record_link_repo=ctx.trace_record_link_repo,
        clock=ctx.clock,
        child_workflow_id_override=payload.child_workflow_id,
        child_workflow_type_override=payload.child_workflow_type,
    )
    if claim_res.is_err:
        raise_temporal_for_domain_error(claim_res.unwrap_err())
    norm = claim_res.unwrap()
    return ProcessProfileReadResponseOutcomeDto(
        outcome=norm.status,
        parent_workflow_id=norm.parent_workflow_id,
        records_published=norm.records_published,
    )


__all__ = [
    "extract_profile_correlation_key",
    "handle_expired_profile_links",
    "process_inbound_profile_batch",
    "process_single_profile_inbound_response",
]

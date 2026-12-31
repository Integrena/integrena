"""Zero-N+1 DIRECT_INGEST Kafka Step-2 handler for async HES On-Demand Profile Read callbacks."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence

import structlog

from audit.stream_archive.ports import StreamAuditTapFrame
from connections import (
    ConnectionProtocol,
    ConnectionSpec,
    JsonBatchMessage,
    PlatformConnectionCategory,
)
from correlation import (
    WorkflowLink,
    WorkflowLinkBatchBindRequest,
    WorkflowLinkBindStatus,
)
from energy.data.repositories import (
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderObisCatalogRepository,
    DatabaseProviderProfileReadRepository,
)
from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    DEFAULT_PROFILE_READ_POLICY_KEY,
    ENERGY_MODULE_NAME,
    EnergyConnectionCategory,
    MeterAssetRepositoryPort,
    ObisCatalogRepositoryPort,
    ProfileReadPolicyConfig,
    ProfileReadRepositoryPort,
)
from energy.domain.policies.profile_read import resolve_profile_read_policy
from energy.use_cases.profile_read._callback_transform import transform_profile_callback_to_mdms
from energy.use_cases.profile_read._stream_persistence import (
    CALLBACK_KAFKA_EVENT_TYPE,
    ParsedStreamFrame,
    decode_stream_frame,
    persist_profile_stream_batch_observability,
)
from energy.use_cases.profile_read.contracts import resolve_profile_read_kafka_workflow_name
from energy.use_cases.profile_read.ports import HesProfileCallbackMapperPort
from energy.use_cases.profile_read.wiring import build_callback_mappers
from pubsub.domain import BatchDisposition, ConsumerVerdict, ReceivedMessage
from runtime.worker import RuntimeContext

logger = structlog.get_logger(__name__)

_MDM_KAFKA_CATEGORIES = (
    EnergyConnectionCategory.MDM.value,
    PlatformConnectionCategory.MESSAGING.value,
)
_DEFAULT_SENTINELS = frozenset({DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL})
_EVENT_TYPE_PREFIX = "energy.profile_read"
_DEFAULT_MDM_TARGET_SYSTEM = "oracle_mdm"


class ProfileReadKafkaCallbackHandler:
    """High-throughput DIRECT_INGEST handler (Scenario 1 & Scenario 2, zero Temporal, zero RustFS)."""

    def __init__(
        self,
        *,
        ctx: RuntimeContext,
        profile_repo: ProfileReadRepositoryPort,
        meter_asset_repo: MeterAssetRepositoryPort,
        obis_catalog_repo: ObisCatalogRepositoryPort | None,
        callback_mappers: Mapping[str, HesProfileCallbackMapperPort],
    ) -> None:
        self._ctx = ctx
        self._profile_repo = profile_repo
        self._asset_repo = meter_asset_repo
        self._obis_repo = obis_catalog_repo
        self._callback_mappers = callback_mappers

    async def _resolve_destination_kafka(
        self, policy: ProfileReadPolicyConfig
    ) -> ConnectionSpec | None:
        res = await self._ctx.find_connection(
            categories=_MDM_KAFKA_CATEGORIES,
            protocol=ConnectionProtocol.KAFKA,
            slug=policy.destination_kafka_connection_slug,
            target_label="MDMS profile Kafka",
        )
        return res.unwrap() if res.is_ok else None

    async def _load_sentinel_canonicals(self) -> frozenset[str]:
        if self._obis_repo is None:
            return _DEFAULT_SENTINELS
        active_defs = await self._obis_repo.list_all_active()
        sentinels = {d.obis_code_canonical for d in active_defs if d.is_diagnostic_sentinel}
        return frozenset(sentinels) if sentinels else _DEFAULT_SENTINELS

    async def handle_batch(self, messages: Sequence[ReceivedMessage]) -> BatchDisposition:
        if not messages:
            return BatchDisposition.ack_all()
        if self._ctx.workflow_link_repo is None:
            logger.error("profile_read_stream_missing_workflow_link_repo")
            return BatchDisposition.nack_all()

        now_utc = self._ctx.clock()
        frames = [decode_stream_frame(m) for m in messages]
        reject_overrides: list[tuple[str, ConsumerVerdict]] = []

        # 1. Bulk correlate Step-1 WAITING links in 1 SQL CTE
        bind_candidates: list[tuple[ParsedStreamFrame, WorkflowLinkBatchBindRequest]] = []
        for f in frames:
            if f.parsed is None or f.parsed.hes_job_id is None or f.parsed.vendor is None:
                reject_overrides.append((f.msg.ack_token, ConsumerVerdict.REJECT))
                continue
            bind_candidates.append(
                (
                    f,
                    WorkflowLinkBatchBindRequest(
                        correlation_key=f"{f.parsed.vendor}:{f.parsed.hes_job_id}",
                        child_workflow_id=f.trace_id,
                        child_trace_id=f.trace_id,
                        vendor=f.parsed.vendor,
                    ),
                )
            )

        bound_frames: list[ParsedStreamFrame] = []
        late_entries: list[tuple[WorkflowLink, str, str, str | None]] = []
        if bind_candidates:
            bind_res = await self._ctx.workflow_link_repo.bind_children_by_correlation_keys(
                module_name=ENERGY_MODULE_NAME,
                requests=[req for _, req in bind_candidates],
                now_utc=now_utc,
            )
            if bind_res.is_err:
                logger.error(
                    "profile_read_stream_bulk_bind_failed",
                    error_code=bind_res.unwrap_err().code,
                )
                return BatchDisposition.nack_all()
            for (frame, _), outcome in zip(bind_candidates, bind_res.unwrap(), strict=True):
                if outcome.status is WorkflowLinkBindStatus.BOUND and outcome.link is not None:
                    frame.bound_link = outcome.link
                    bound_frames.append(frame)
                elif (
                    frame.replay_id is not None
                    and outcome.link is not None
                    and outcome.status
                    in (
                        WorkflowLinkBindStatus.DUPLICATE_CALLBACK,
                        WorkflowLinkBindStatus.ALREADY_EXPIRED,
                    )
                ):
                    frame.bound_link = outcome.link
                    frame.is_replay_append = True
                    bound_frames.append(frame)
                elif outcome.status is WorkflowLinkBindStatus.NOT_FOUND:
                    frame.quarantine_code = "CALLBACK_ORPHAN_JOB_ID"
                    frame.remediation_hint = (
                        "No pending Step-1 profile read link matched this vendor:hesJobId. "
                        "Verify Step 1 dispatched successfully or replay after resolving correlation."
                    )
                    reject_overrides.append((frame.msg.ack_token, ConsumerVerdict.REJECT))
                elif (
                    outcome.status is WorkflowLinkBindStatus.ALREADY_EXPIRED
                    and outcome.link is not None
                ):
                    late_entries.append(
                        (
                            outcome.link,
                            frame.trace_id,
                            outcome.link.child_workflow_type or CALLBACK_KAFKA_EVENT_TYPE,
                            frame.trace_id,
                        )
                    )

        # 2. Bulk load commands, batches, meter assets, policy, sentinels, and destination Kafka
        policy = await resolve_profile_read_policy(
            self._ctx.policy_repo, policy_key=DEFAULT_PROFILE_READ_POLICY_KEY
        )
        kafka_conn = await self._resolve_destination_kafka(policy)
        target_system = (
            kafka_conn.vendor.strip().lower()
            if kafka_conn is not None and kafka_conn.vendor.strip()
            else _DEFAULT_MDM_TARGET_SYSTEM
        )
        outbound_messages: list[JsonBatchMessage] = []
        outbound_frames: list[ParsedStreamFrame] = []

        if bound_frames:
            job_keys = [
                (f.parsed.vendor, f.parsed.hes_job_id)
                for f in bound_frames
                if f.parsed is not None and f.parsed.vendor and f.parsed.hes_job_id
            ]
            (
                cmds_by_key,
                batches_by_id,
            ) = await self._profile_repo.get_commands_and_batches_by_hes_job_ids(job_keys)
            device_ids = tuple({cmd.device_id for cmd in cmds_by_key.values()})
            assets_by_serial = (
                await self._asset_repo.get_current_by_serials(device_ids) if device_ids else {}
            )
            sentinels = await self._load_sentinel_canonicals()

            for frame in bound_frames:
                if frame.parsed is None or not frame.parsed.vendor or not frame.parsed.hes_job_id:
                    continue
                cmd = cmds_by_key.get((frame.parsed.vendor, frame.parsed.hes_job_id))
                batch = batches_by_id.get(cmd.batch_id) if cmd is not None else None
                if cmd is None or batch is None:
                    frame.quarantine_code = "CALLBACK_COMMAND_NOT_FOUND"
                    frame.remediation_hint = (
                        "Workflow link bound but backing profile_read_command or batch is missing."
                    )
                    continue
                frame.command = cmd
                frame.batch = batch
                frame.kafka_wf_type = resolve_profile_read_kafka_workflow_name(
                    batch.profile_name, batch.command_to
                )
                asset = assets_by_serial.get(cmd.device_id)
                tz = (
                    asset.iana_timezone
                    if asset is not None and asset.iana_timezone
                    else policy.iana_timezone
                )
                transformed = transform_profile_callback_to_mdms(
                    parsed=frame.parsed,
                    vendor=frame.parsed.vendor,
                    batch=batch,
                    command=cmd,
                    iana_timezone=tz,
                    policy=policy,
                    sentinel_canonical_codes=sentinels,
                    callback_mappers=self._callback_mappers,
                    now_utc=now_utc,
                )
                frame.transformed = transformed
                frame.outbound_bytes = transformed.outcome_bytes
                outbound_frames.append(frame)
                outbound_messages.append(
                    JsonBatchMessage(
                        topic=transformed.outcome_topic,
                        key=cmd.device_id,
                        payload_bytes=transformed.outcome_bytes,
                        correlation_id=frame.trace_id,
                        event_type=f"{_EVENT_TYPE_PREFIX}.{batch.profile_name.value.lower()}",
                    )
                )
                if transformed.status_topic and transformed.status_bytes is not None:
                    outbound_messages.append(
                        JsonBatchMessage(
                            topic=transformed.status_topic,
                            key=cmd.device_id,
                            payload_bytes=transformed.status_bytes,
                            correlation_id=frame.trace_id,
                            event_type=f"{_EVENT_TYPE_PREFIX}.command_status",
                        )
                    )

        # 3. Single pipelined batch publish to outbound Kafka (MDM or Integrena)
        if outbound_messages:
            pub_res = await self._ctx.message_publisher.publish_json_batch(
                messages=outbound_messages, connection=kafka_conn
            )
            if pub_res.is_err:
                logger.error(
                    "profile_read_stream_outbound_publish_failed",
                    count=len(outbound_messages),
                    error_code=pub_res.unwrap_err().code,
                )
                return BatchDisposition.nack_all()

        # 4. Single pipelined Audit Tap publish (<2ms, zero RustFS on hot path)
        hot_refs_by_trace: dict[str, str] = {}
        if self._ctx.stream_audit_tap is not None:
            tap_frames = [
                StreamAuditTapFrame(
                    trace_id=f.trace_id,
                    inbound_bytes=f.msg.payload_bytes,
                    outbound_bytes=f.outbound_bytes,
                    transform_meta={
                        "vendor": (f.parsed.vendor if f.parsed and f.parsed.vendor else "unknown"),
                        "hes_job_id": (
                            f.parsed.hes_job_id if f.parsed and f.parsed.hes_job_id else ""
                        ),
                        "records": str(len(f.transformed.captures) if f.transformed else 0),
                    },
                )
                for f in frames
            ]
            tap_res = await self._ctx.stream_audit_tap.publish_tap_batch(tap_frames)
            if tap_res.is_err:
                logger.error(
                    "profile_read_stream_audit_tap_failed",
                    error_code=tap_res.unwrap_err().code,
                )
                return BatchDisposition.nack_all()
            for f, ref in zip(frames, tap_res.unwrap(), strict=True):
                hot_refs_by_trace[f.trace_id] = ref.to_uri()

        # 5. Bulk persist unified observability & terminal state (zero N+1)
        ok = await persist_profile_stream_batch_observability(
            ctx=self._ctx,
            profile_repo=self._profile_repo,
            frames=frames,
            outbound_frames=outbound_frames,
            late_entries=late_entries,
            hot_refs_by_trace=hot_refs_by_trace,
            target_system=target_system,
            now_utc=now_utc,
        )
        if not ok:
            return BatchDisposition.nack_all()

        return BatchDisposition(
            default_verdict=ConsumerVerdict.ACK, overrides=tuple(reject_overrides)
        )


def build_profile_read_kafka_callback_handler(
    ctx: RuntimeContext,
) -> Callable[[Sequence[ReceivedMessage]], Awaitable[BatchDisposition]]:
    """Declarative DIRECT_INGEST factory referenced by ``PROFILE_READ_SLICE``."""
    handler = ProfileReadKafkaCallbackHandler(
        ctx=ctx,
        profile_repo=DatabaseProviderProfileReadRepository(ctx.db_provider),
        meter_asset_repo=DatabaseProviderMeterAssetRepository(ctx.db_provider),
        obis_catalog_repo=DatabaseProviderObisCatalogRepository(ctx.db_provider),
        callback_mappers=build_callback_mappers(),
    )
    return handler.handle_batch


__all__ = [
    "ProfileReadKafkaCallbackHandler",
    "build_profile_read_kafka_callback_handler",
]

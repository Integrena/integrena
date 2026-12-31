"""Temporal activities for async HES profile callbacks and 60s expiry sweep."""

from __future__ import annotations

from collections.abc import Mapping

from temporalio import activity

from connections import ConnectionProtocol, ConnectionSpec, PlatformConnectionCategory
from correlation import WorkflowLinkBindStatus, WorkflowLinkErrorCode, WorkflowLinkStatus
from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    ENERGY_MODULE_NAME,
    CanonicalProfileCapture,
    EnergyConnectionCategory,
    MeterAssetRepositoryPort,
    ObisCatalogRepositoryPort,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadPolicyConfig,
    ProfileReadRepositoryPort,
)
from energy.domain.policies.profile_read import resolve_profile_read_policy
from energy.use_cases.profile_read._callback_loader import load_and_parse_callback
from energy.use_cases.profile_read._expiry_sweep import execute_profile_expiry_sweep
from energy.use_cases.profile_read._publisher import publish_terminal_profile_outcome
from energy.use_cases.profile_read.contracts import (
    ACTIVITY_PROCESS_PROFILE_READ_CALLBACK,
    ACTIVITY_SWEEP_EXPIRED_PROFILE_LINKS,
    ProcessProfileReadCallbackInput,
    ProcessProfileReadCallbackOutcomeDto,
    ProfileReadCallbackOutcome,
    ProfileReadExpirySweepInput,
    ProfileReadExpirySweepOutcomeDto,
)
from energy.use_cases.profile_read.ports import HesProfileCallbackMapperPort
from runtime.worker import RuntimeContext
from seedwork import ErrorCategory
from temporal.errors import raise_temporal_for_domain_error, raise_temporal_non_retryable_error
from temporal.registry import ActivityQueueTarget, activity_tier

_MDM_KAFKA_CATEGORIES = (
    EnergyConnectionCategory.MDM.value,
    PlatformConnectionCategory.MESSAGING.value,
)
_DEFAULT_SENTINELS = frozenset({DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL})


class ProfileReadCallbackActivities:
    """Activities processing async HES callbacks (OCP by vendor) and sweeping expired links."""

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

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_PROCESS_PROFILE_READ_CALLBACK)
    async def process_async_callback(
        self, payload: ProcessProfileReadCallbackInput
    ) -> ProcessProfileReadCallbackOutcomeDto:
        """Bind async HES callback to parent dispatch run, normalize via OCP mapper, publish."""
        if self._ctx.workflow_link_repo is None:
            raise_temporal_non_retryable_error(
                code=WorkflowLinkErrorCode.UNAVAILABLE.value,
                message="workflow_link_repo must be configured for async profile callbacks.",
            )

        now_utc = self._ctx.clock()
        parsed_res = await load_and_parse_callback(self._ctx, payload)
        if parsed_res.is_err:
            err = parsed_res.unwrap_err()
            if err.category is ErrorCategory.VALIDATION:
                return ProcessProfileReadCallbackOutcomeDto(
                    outcome=ProfileReadCallbackOutcome.INVALID_CALLBACK_PAYLOAD.value
                )
            raise_temporal_for_domain_error(err)
        parsed = parsed_res.unwrap()
        if not parsed.hes_job_id or not parsed.vendor:
            return ProcessProfileReadCallbackOutcomeDto(
                outcome=ProfileReadCallbackOutcome.INVALID_CALLBACK_MISSING_JOB_ID.value
            )

        vendor = parsed.vendor
        corr_key = f"{vendor}:{parsed.hes_job_id}"
        bind_res = await self._ctx.workflow_link_repo.bind_child_by_correlation_key(
            module_name=ENERGY_MODULE_NAME,
            correlation_key=corr_key,
            child_workflow_id=payload.child_workflow_id,
            child_workflow_type=payload.child_workflow_type,
            child_trace_id=payload.callback.trace_id,
            connection_id=payload.callback.connection_id,
            vendor=vendor,
            now_utc=now_utc,
        )
        if bind_res.is_err:
            raise_temporal_for_domain_error(bind_res.unwrap_err())
        outcome = bind_res.unwrap()

        if outcome.status is WorkflowLinkBindStatus.NOT_FOUND:
            return ProcessProfileReadCallbackOutcomeDto(
                outcome=ProfileReadCallbackOutcome.NOT_FOUND.value
            )
        if outcome.status is WorkflowLinkBindStatus.DUPLICATE_CALLBACK:
            return ProcessProfileReadCallbackOutcomeDto(
                outcome=ProfileReadCallbackOutcome.DUPLICATE_IGNORED.value,
                parent_workflow_id=(
                    outcome.link.parent_workflow_id if outcome.link is not None else None
                ),
            )
        if outcome.status is WorkflowLinkBindStatus.ALREADY_EXPIRED and outcome.link is not None:
            late_res = await self._ctx.workflow_link_repo.record_late_callback_link(
                parent_link=outcome.link,
                child_workflow_id=payload.child_workflow_id,
                child_workflow_type=payload.child_workflow_type,
                child_trace_id=payload.callback.trace_id,
                now_utc=now_utc,
            )
            if late_res.is_err:
                raise_temporal_for_domain_error(late_res.unwrap_err())
            return ProcessProfileReadCallbackOutcomeDto(
                outcome=ProfileReadCallbackOutcome.LATE_SUPPRESSED.value,
                parent_workflow_id=outcome.link.parent_workflow_id,
            )

        link = outcome.link
        if link is None:
            return ProcessProfileReadCallbackOutcomeDto(
                outcome=ProfileReadCallbackOutcome.NOT_FOUND.value
            )

        command = await self._profile_repo.get_command_by_hes_job_id(
            hes_vendor=vendor, hes_job_id=parsed.hes_job_id
        )
        if command is None:
            fail_res = await self._ctx.workflow_link_repo.mark_link_terminal(
                child_workflow_id=payload.child_workflow_id,
                status=WorkflowLinkStatus.FAILED,
                completed_at_utc=self._ctx.clock(),
            )
            if fail_res.is_err:
                raise_temporal_for_domain_error(fail_res.unwrap_err())
            return ProcessProfileReadCallbackOutcomeDto(
                outcome=ProfileReadCallbackOutcome.COMMAND_NOT_FOUND.value,
                parent_workflow_id=link.parent_workflow_id,
            )
        batch = await self._profile_repo.get_batch_by_id(command.batch_id)
        if batch is None:
            fail_res = await self._ctx.workflow_link_repo.mark_link_terminal(
                child_workflow_id=payload.child_workflow_id,
                status=WorkflowLinkStatus.FAILED,
                completed_at_utc=self._ctx.clock(),
            )
            if fail_res.is_err:
                raise_temporal_for_domain_error(fail_res.unwrap_err())
            return ProcessProfileReadCallbackOutcomeDto(
                outcome=ProfileReadCallbackOutcome.BATCH_NOT_FOUND.value,
                parent_workflow_id=link.parent_workflow_id,
                command_id=command.id,
            )

        policy = await resolve_profile_read_policy(
            self._ctx.policy_repo, policy_key=payload.callback.policy_key
        )
        kafka_conn = await self._resolve_destination_kafka(policy)
        assets = await self._asset_repo.get_current_by_serials((command.device_id,))
        asset = assets.get(command.device_id)
        tz = (
            asset.iana_timezone
            if asset is not None and asset.iana_timezone
            else policy.iana_timezone
        )
        sentinels = await self._load_sentinel_canonicals()

        captures: tuple[CanonicalProfileCapture, ...] = ()
        err_code: str | None = None
        err_msg: str | None = None
        if parsed.error_message is not None:
            cmd_status = ProfileReadCommandStatus.FAILED
            err_code = ProfileReadErrorCode.COMMUNICATION_FAILURE.value
            err_msg = parsed.error_message
            link_status = WorkflowLinkStatus.FAILED
        else:
            mapper = self._callback_mappers.get(vendor)
            if mapper is None:
                cmd_status = ProfileReadCommandStatus.FAILED
                err_code = ProfileReadErrorCode.PROFILE_NOT_SUPPORTED.value
                err_msg = f"No async callback mapper registered for HES vendor '{vendor}'."
                link_status = WorkflowLinkStatus.FAILED
            else:
                mapped_res = mapper.map_callback_envelopes(
                    parsed.envelopes,
                    start_utc=batch.start_date_utc,
                    end_utc=batch.end_date_utc,
                    sentinel_canonical_codes=sentinels,
                    include_vendor_diagnostic_registers=policy.include_vendor_diagnostic_registers,
                )
                if mapped_res.is_err:
                    cmd_status = ProfileReadCommandStatus.FAILED
                    err_code = ProfileReadErrorCode.INTERNAL_ERROR.value
                    err_msg = mapped_res.unwrap_err().message
                    link_status = WorkflowLinkStatus.FAILED
                else:
                    captures = mapped_res.unwrap()
                    cmd_status = (
                        ProfileReadCommandStatus.SUCCESS
                        if captures
                        else ProfileReadCommandStatus.NO_DATA
                    )
                    link_status = WorkflowLinkStatus.COMPLETED

        pub_res = await publish_terminal_profile_outcome(
            ctx=self._ctx,
            profile_repo=self._profile_repo,
            batch=batch,
            command=command,
            status=cmd_status,
            attempts_used=command.attempts_used,
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            captures=captures,
            bronze_uri=parsed.bronze_uri or command.bronze_uri,
            hes_vendor=vendor,
            hes_connection_id=command.hes_connection_id,
            error_code=err_code,
            error_message=err_msg,
            delivery_correlation_id=payload.child_workflow_id,
        )
        if pub_res.is_err:
            raise_temporal_for_domain_error(pub_res.unwrap_err())

        mark_link_res = await self._ctx.workflow_link_repo.mark_link_terminal(
            child_workflow_id=payload.child_workflow_id,
            status=link_status,
            completed_at_utc=self._ctx.clock(),
        )
        if mark_link_res.is_err:
            raise_temporal_for_domain_error(mark_link_res.unwrap_err())

        fin_res = await self._profile_repo.finalize_batch(
            batch_id=batch.id, now_utc=self._ctx.clock()
        )
        if fin_res.is_err:
            raise_temporal_for_domain_error(fin_res.unwrap_err())

        return ProcessProfileReadCallbackOutcomeDto(
            outcome=cmd_status.value,
            parent_workflow_id=link.parent_workflow_id,
            command_id=command.id,
            batch_id=batch.id,
            records_published=len(captures),
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_SWEEP_EXPIRED_PROFILE_LINKS)
    async def sweep_expired_links(
        self, payload: ProfileReadExpirySweepInput
    ) -> ProfileReadExpirySweepOutcomeDto:
        """Claim overdue WAITING links and crash-safely reconcile overdue AWAITING commands."""
        policy = await resolve_profile_read_policy(
            self._ctx.policy_repo, policy_key=payload.policy_key
        )
        kafka_conn = await self._resolve_destination_kafka(policy)
        return await execute_profile_expiry_sweep(
            ctx=self._ctx,
            profile_repo=self._profile_repo,
            asset_repo=self._asset_repo,
            policy=policy,
            kafka_conn=kafka_conn,
            limit=payload.limit,
        )


__all__ = ["ProfileReadCallbackActivities"]

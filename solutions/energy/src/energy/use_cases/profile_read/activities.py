"""Thin Temporal @activity.defn facade wiring DI & tiers to Profile Read dispatch/response."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime

from temporalio import activity

from command_dispatch import (
    CommandItemOutcome,
    group_items_by_vendor,
    run_bounded_command_batch,
)
from connectors.runtime.rest_query import RestWireQueryClientPort
from connectors.runtime.result_delivery import resolve_kafka_target
from energy.domain.catalog import (
    PROFILE_READ_INBOUND_EVENT_TYPE,
    PROFILE_READ_INBOUND_HANDLER_KEY,
)
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    HesProfilePayloadMapperPort,
    MeterAssetRepositoryPort,
    MeterHesBindingRepositoryPort,
    ObisCatalogRepositoryPort,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadRepositoryPort,
)
from energy.domain.policies.profile_read import resolve_profile_read_policy
from energy.mappers.zonos.profile_mapper import build_hes_profile_payload_mappers
from energy.use_cases.profile_read.dispatch import (
    DEFAULT_MDM_TARGET_SYSTEM,
    MDM_KAFKA_CATEGORIES,
    execute_single_profile_command,
    load_diagnostic_sentinels,
    publish_terminal_profile_outcome,
)
from energy.use_cases.profile_read.response import (
    extract_profile_correlation_key,
    process_inbound_profile_batch,
    process_single_profile_inbound_response,
)
from energy.use_cases.profile_read.workflow import (
    ACTIVITY_EXECUTE_PROFILE_CHUNK,
    ACTIVITY_FINALIZE_PROFILE_BATCH,
    ACTIVITY_LOAD_DUE_PROFILE_CHUNK,
    ACTIVITY_PROCESS_PROFILE_READ_RESPONSE,
    ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES,
    UNBOUND_VENDOR_BUCKET,
    ExecuteProfileChunkInput,
    ExecuteProfileChunkResult,
    FinalizeProfileBatchInput,
    LoadDueProfileChunkInput,
    LoadDueProfileChunkResult,
    ProcessProfileReadResponseInput,
    ProcessProfileReadResponseOutcomeDto,
    ProfileReadBatchOutcomeDto,
    PublishExpiredOutcomesInput,
    VendorCommandGroupDto,
)
from ingress import InboundBindingConfig, InboundMessage, InboundOutcome
from runtime.worker import RuntimeContext
from seedwork import DomainError, Result
from temporal.errors import raise_temporal_for_domain_error
from temporal.registry import ActivityQueueTarget, activity_tier

_DEFAULT_DISPATCH_LEASE_SECONDS = 300


class ProfileReadActivities:
    """Thin Temporal @activity.defn adapter delegating Step 1 to dispatch.py & Step 2 to response.py."""

    def __init__(
        self,
        *,
        ctx: RuntimeContext,
        profile_repo: ProfileReadRepositoryPort,
        meter_asset_repo: MeterAssetRepositoryPort,
        meter_hes_binding_repo: MeterHesBindingRepositoryPort | None = None,
        obis_catalog_repo: ObisCatalogRepositoryPort | None = None,
        profile_clients: Mapping[str, RestWireQueryClientPort] | None = None,
        payload_mappers: Mapping[str, HesProfilePayloadMapperPort] | None = None,
    ) -> None:
        self._ctx = ctx
        self._profile_repo = profile_repo
        self._asset_repo = meter_asset_repo
        self._binding_repo = meter_hes_binding_repo
        self._obis_repo = obis_catalog_repo
        self._profile_clients: Mapping[str, RestWireQueryClientPort] = dict(profile_clients or {})
        self._payload_mappers: Mapping[str, HesProfilePayloadMapperPort] = (
            dict(payload_mappers)
            if payload_mappers is not None
            else dict(build_hes_profile_payload_mappers())
        )

    def build_inbound_binding(self) -> InboundBindingConfig:
        """Return the Platform Ingress binding reused across Kafka, Webhook, API, SFTP."""
        return InboundBindingConfig(
            handler_key=PROFILE_READ_INBOUND_HANDLER_KEY,
            module_name=ENERGY_MODULE_NAME,
            event_type=PROFILE_READ_INBOUND_EVENT_TYPE,
            process_batch=self.process_inbound_batch,
            extract_correlation_key=extract_profile_correlation_key,
            require_correlation_match=True,
            orphan_quarantine_code="PROFILE_RESPONSE_ORPHAN_JOB_ID",
            orphan_remediation_hint=(
                "No pending profile read link matched this vendor:hesJobId. "
                "Verify the outbound dispatch succeeded or replay after resolving correlation."
            ),
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_LOAD_DUE_PROFILE_CHUNK)
    async def load_due_chunk(self, payload: LoadDueProfileChunkInput) -> LoadDueProfileChunkResult:
        now_utc = datetime.fromisoformat(payload.now_iso_utc).astimezone(UTC)
        chunk = await self._profile_repo.claim_due_chunk(
            batch_id=payload.batch_id,
            now_utc=now_utc,
            lease_seconds=_DEFAULT_DISPATCH_LEASE_SECONDS,
            limit=payload.limit,
        )
        serials = tuple({cmd.device_id for cmd in chunk.claimed_commands})
        bindings = (
            await self._binding_repo.get_by_serials(serials)
            if serials and self._binding_repo is not None
            else {}
        )
        groups = group_items_by_vendor(
            chunk.claimed_commands,
            id_fn=lambda cmd: cmd.id,
            vendor_fn=lambda cmd: (
                bindings[cmd.device_id].hes_vendor if cmd.device_id in bindings else None
            ),
            unbound_bucket=UNBOUND_VENDOR_BUCKET,
        )
        return LoadDueProfileChunkResult(
            expired_command_ids=chunk.expired_command_ids,
            vendor_groups=tuple(
                VendorCommandGroupDto(vendor=g.vendor, command_ids=g.item_ids) for g in groups
            ),
            next_wake_iso_utc=(
                chunk.next_wake_utc.astimezone(UTC).isoformat()
                if chunk.next_wake_utc is not None
                else None
            ),
            has_unfinished_commands=chunk.has_unfinished_commands,
        )

    @activity_tier((ActivityQueueTarget.DEFAULT, ActivityQueueTarget.EGRESS))
    @activity.defn(name=ACTIVITY_EXECUTE_PROFILE_CHUNK)
    async def execute_profile_chunk(
        self, payload: ExecuteProfileChunkInput
    ) -> ExecuteProfileChunkResult:
        batch = await self._profile_repo.get_batch_by_id(payload.batch_id)
        if batch is None or not payload.command_ids:
            return ExecuteProfileChunkResult(0, 0, 0)
        loaded = await self._profile_repo.get_commands_by_ids(payload.command_ids)
        commands = tuple(cmd for cmd in loaded if not cmd.is_terminal)
        if not commands:
            return ExecuteProfileChunkResult(0, 0, 0)
        serials = tuple({cmd.device_id for cmd in commands})
        assets = await self._asset_repo.get_current_by_serials(serials)
        bindings = (
            await self._binding_repo.get_by_serials(serials)
            if self._binding_repo is not None
            else {}
        )
        policy = await resolve_profile_read_policy(
            self._ctx.policy_repo, policy_key=payload.policy_key
        )
        kafka_conn, _ = await resolve_kafka_target(
            self._ctx,
            categories=MDM_KAFKA_CATEGORIES,
            slug=policy.destination_kafka_connection_slug,
            target_label="MDMS profile Kafka",
            default_target_system=DEFAULT_MDM_TARGET_SYSTEM,
        )
        sentinels = await load_diagnostic_sentinels(self._obis_repo)

        batch_res = await run_bounded_command_batch(
            commands,
            lambda cmd: execute_single_profile_command(
                ctx=self._ctx,
                profile_repo=self._profile_repo,
                profile_clients=self._profile_clients,
                payload_mappers=self._payload_mappers,
                batch=batch,
                command=cmd,
                binding=bindings.get(cmd.device_id),
                asset=assets.get(cmd.device_id),
                policy=policy,
                kafka_conn=kafka_conn,
                sentinel_canonical_codes=sentinels,
            ),
        )
        if batch_res.is_err:
            raise_temporal_for_domain_error(batch_res.unwrap_err())
        summary = batch_res.unwrap()
        return ExecuteProfileChunkResult(
            processed_count=summary.processed_count,
            terminal_count=summary.terminal_count,
            retry_scheduled_count=summary.retry_scheduled_count,
            awaiting_response_count=summary.awaiting_response_count,
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES)
    async def publish_expired_outcomes(self, payload: PublishExpiredOutcomesInput) -> int:
        batch = await self._profile_repo.get_batch_by_id(payload.batch_id)
        if batch is None or not payload.command_ids:
            return 0
        loaded = await self._profile_repo.get_commands_by_ids(payload.command_ids)
        commands = tuple(cmd for cmd in loaded if cmd.delivery_ledger_id is None)
        if not commands:
            return 0
        serials = tuple({cmd.device_id for cmd in commands})
        assets = await self._asset_repo.get_current_by_serials(serials)
        policy = await resolve_profile_read_policy(
            self._ctx.policy_repo, policy_key=payload.policy_key
        )
        kafka_conn, _ = await resolve_kafka_target(
            self._ctx,
            categories=MDM_KAFKA_CATEGORIES,
            slug=policy.destination_kafka_connection_slug,
            target_label="MDMS profile Kafka",
            default_target_system=DEFAULT_MDM_TARGET_SYSTEM,
        )

        async def _publish_one(cmd: ProfileReadCommand) -> Result[CommandItemOutcome, DomainError]:
            asset = assets.get(cmd.device_id)
            tz = asset.iana_timezone if asset and asset.iana_timezone else policy.iana_timezone
            return await publish_terminal_profile_outcome(
                ctx=self._ctx,
                profile_repo=self._profile_repo,
                batch=batch,
                command=cmd,
                status=ProfileReadCommandStatus.EXPIRED,
                attempts_used=cmd.attempts_used,
                iana_timezone=tz,
                policy=policy,
                kafka_conn=kafka_conn,
                hes_vendor=cmd.hes_vendor,
                hes_connection_id=cmd.hes_connection_id,
                bronze_uri=cmd.bronze_uri,
                error_code=cmd.error_code or ProfileReadErrorCode.COMMAND_EXPIRED.value,
                error_message=cmd.error_message or "Command expired before completion.",
            )

        batch_res = await run_bounded_command_batch(commands, _publish_one)
        if batch_res.is_err:
            raise_temporal_for_domain_error(batch_res.unwrap_err())
        return batch_res.unwrap().processed_count

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_FINALIZE_PROFILE_BATCH)
    async def finalize_batch(
        self, payload: FinalizeProfileBatchInput
    ) -> ProfileReadBatchOutcomeDto:
        res = await self._profile_repo.finalize_batch(
            batch_id=payload.batch_id, now_utc=self._ctx.clock()
        )
        if res.is_err:
            raise_temporal_for_domain_error(res.unwrap_err())
        batch = res.unwrap()
        return ProfileReadBatchOutcomeDto(
            batch_id=batch.id,
            status=batch.status.value,
            total_devices=batch.total_devices,
            succeeded_count=batch.succeeded_count,
            partial_count=batch.partial_count,
            no_data_count=batch.no_data_count,
            failed_count=batch.failed_count,
            expired_count=batch.expired_count,
        )

    async def process_inbound_batch(
        self, messages: Sequence[InboundMessage]
    ) -> tuple[InboundOutcome, ...]:
        return await process_inbound_profile_batch(
            messages,
            ctx=self._ctx,
            profile_repo=self._profile_repo,
            asset_repo=self._asset_repo,
            obis_repo=self._obis_repo,
            payload_mappers=self._payload_mappers,
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_PROCESS_PROFILE_READ_RESPONSE)
    async def process_inbound_response(
        self, payload: ProcessProfileReadResponseInput
    ) -> ProcessProfileReadResponseOutcomeDto:
        return await process_single_profile_inbound_response(
            payload,
            ctx=self._ctx,
            binding=self.build_inbound_binding(),
        )


__all__ = ["ProfileReadActivities"]

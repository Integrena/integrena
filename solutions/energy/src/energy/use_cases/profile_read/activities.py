"""Temporal activities for HES On-Demand Profile Reads (DEFAULT control + EGRESS bulkheads)."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from datetime import UTC, datetime

from temporalio import activity

from connections import ConnectionProtocol, ConnectionSpec, PlatformConnectionCategory
from energy.domain.models import (
    DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL,
    EnergyConnectionCategory,
    MeterAssetRepositoryPort,
    MeterHesBindingRepositoryPort,
    ObisCatalogRepositoryPort,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadPolicyConfig,
    ProfileReadRepositoryPort,
)
from energy.domain.policies.profile_read import resolve_profile_read_policy
from energy.use_cases.profile_read._executor import execute_single_profile_command
from energy.use_cases.profile_read._publisher import (
    CommandExecutionOutcome,
    publish_terminal_profile_outcome,
)
from energy.use_cases.profile_read.contracts import (
    ACTIVITY_EXECUTE_PROFILE_CHUNK,
    ACTIVITY_FINALIZE_PROFILE_BATCH,
    ACTIVITY_LOAD_DUE_PROFILE_CHUNK,
    ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES,
    UNBOUND_VENDOR_BUCKET,
    ExecuteProfileChunkInput,
    ExecuteProfileChunkResult,
    FinalizeProfileBatchInput,
    LoadDueProfileChunkInput,
    LoadDueProfileChunkResult,
    ProfileReadBatchOutcomeDto,
    PublishExpiredOutcomesInput,
    VendorCommandGroupDto,
)
from energy.use_cases.profile_read.ports import HesProfileReaderPort
from runtime.worker import RuntimeContext
from seedwork import DomainError, Result, run_bounded_async
from temporal.registry import ActivityQueueTarget, activity_tier

_DEFAULT_DISPATCH_LEASE_SECONDS = 300
_MAX_EGRESS_CONCURRENCY = 16
_MDM_KAFKA_CATEGORIES = (
    EnergyConnectionCategory.MDM.value,
    PlatformConnectionCategory.MESSAGING.value,
)
_DEFAULT_SENTINELS = frozenset({DEFAULT_DIAGNOSTIC_SENTINEL_OBIS_CANONICAL})


class ProfileReadActivities:
    """Activity bundle orchestrating chunked HES profile reads across DEFAULT & EGRESS queues."""

    def __init__(
        self,
        *,
        ctx: RuntimeContext,
        profile_repo: ProfileReadRepositoryPort,
        meter_asset_repo: MeterAssetRepositoryPort,
        meter_hes_binding_repo: MeterHesBindingRepositoryPort,
        obis_catalog_repo: ObisCatalogRepositoryPort | None,
        readers: Mapping[str, HesProfileReaderPort],
    ) -> None:
        self._ctx = ctx
        self._profile_repo = profile_repo
        self._asset_repo = meter_asset_repo
        self._binding_repo = meter_hes_binding_repo
        self._obis_repo = obis_catalog_repo
        self._readers = readers

    async def _load_policy(self, policy_key: str) -> ProfileReadPolicyConfig:
        return await resolve_profile_read_policy(self._ctx.policy_repo, policy_key=policy_key)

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
    @activity.defn(name=ACTIVITY_LOAD_DUE_PROFILE_CHUNK)
    async def load_due_chunk(self, payload: LoadDueProfileChunkInput) -> LoadDueProfileChunkResult:
        """Reclaim stale leases, mark expired rows, claim due chunk, and group by HES vendor."""
        now_utc = datetime.fromisoformat(payload.now_iso_utc).astimezone(UTC)
        chunk = await self._profile_repo.claim_due_chunk(
            batch_id=payload.batch_id,
            now_utc=now_utc,
            lease_seconds=_DEFAULT_DISPATCH_LEASE_SECONDS,
            limit=payload.limit,
        )
        serials = tuple({cmd.device_id for cmd in chunk.claimed_commands})
        bindings = await self._binding_repo.get_by_serials(serials) if serials else {}
        grouped: dict[str, list[str]] = defaultdict(list)
        for cmd in chunk.claimed_commands:
            binding = bindings.get(cmd.device_id)
            vendor_key = (
                binding.hes_vendor.strip().lower()
                if binding is not None and binding.hes_vendor.strip()
                else UNBOUND_VENDOR_BUCKET
            )
            grouped[vendor_key].append(cmd.id)

        groups = tuple(
            VendorCommandGroupDto(vendor=v, command_ids=tuple(ids))
            for v, ids in sorted(grouped.items())
        )
        return LoadDueProfileChunkResult(
            expired_command_ids=chunk.expired_command_ids,
            vendor_groups=groups,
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
        """Execute a vendor-grouped chunk with bounded concurrency (zero open DB tx during I/O)."""
        batch = await self._profile_repo.get_batch_by_id(payload.batch_id)
        if batch is None or not payload.command_ids:
            return ExecuteProfileChunkResult(0, 0, 0)
        loaded = await self._profile_repo.get_commands_by_ids(payload.command_ids)
        commands = tuple(cmd for cmd in loaded if not cmd.is_terminal)
        if not commands:
            return ExecuteProfileChunkResult(0, 0, 0)

        serials = tuple({cmd.device_id for cmd in commands})
        assets = await self._asset_repo.get_current_by_serials(serials)
        bindings = await self._binding_repo.get_by_serials(serials)
        policy = await self._load_policy(payload.policy_key)
        kafka_conn = await self._resolve_destination_kafka(policy)
        sentinels = await self._load_sentinel_canonicals()

        async def _run_one(
            cmd: ProfileReadCommand,
        ) -> Result[CommandExecutionOutcome, DomainError]:
            return await execute_single_profile_command(
                ctx=self._ctx,
                profile_repo=self._profile_repo,
                readers=self._readers,
                batch=batch,
                command=cmd,
                binding=bindings.get(cmd.device_id),
                asset=assets.get(cmd.device_id),
                policy=policy,
                kafka_conn=kafka_conn,
                sentinel_canonical_codes=sentinels,
            )

        results = await run_bounded_async(
            commands, _run_one, max_concurrency=_MAX_EGRESS_CONCURRENCY
        )
        failures = [res.unwrap_err() for res in results if res.is_err]
        if failures:
            first = failures[0]
            raise RuntimeError(
                f"{len(failures)} profile read command(s) failed terminal delivery/persistence "
                f"(first={first.code}: {first.message})"
            )
        outcomes = [res.unwrap() for res in results]
        return ExecuteProfileChunkResult(
            processed_count=len(outcomes),
            terminal_count=sum(1 for o in outcomes if o.is_terminal),
            retry_scheduled_count=sum(1 for o in outcomes if o.is_retry_scheduled),
        )

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_PUBLISH_EXPIRED_PROFILE_OUTCOMES)
    async def publish_expired_outcomes(self, payload: PublishExpiredOutcomesInput) -> int:
        """Publish terminal EXPIRED UTF-8 JSON arrays for commands expired by deadline."""
        batch = await self._profile_repo.get_batch_by_id(payload.batch_id)
        if batch is None or not payload.command_ids:
            return 0
        loaded = await self._profile_repo.get_commands_by_ids(payload.command_ids)
        commands = tuple(cmd for cmd in loaded if cmd.delivery_ledger_id is None)
        if not commands:
            return 0
        serials = tuple({cmd.device_id for cmd in commands})
        assets = await self._asset_repo.get_current_by_serials(serials)
        policy = await self._load_policy(payload.policy_key)
        kafka_conn = await self._resolve_destination_kafka(policy)

        async def _publish_one(
            cmd: ProfileReadCommand,
        ) -> Result[CommandExecutionOutcome, DomainError]:
            asset = assets.get(cmd.device_id)
            tz = (
                asset.iana_timezone
                if asset is not None and asset.iana_timezone
                else policy.iana_timezone
            )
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

        results = await run_bounded_async(
            commands, _publish_one, max_concurrency=_MAX_EGRESS_CONCURRENCY
        )
        failures = [res.unwrap_err() for res in results if res.is_err]
        if failures:
            first = failures[0]
            raise RuntimeError(
                f"{len(failures)} expired profile outcome(s) failed Kafka delivery/persistence "
                f"(first={first.code}: {first.message})"
            )
        return len(results)

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_FINALIZE_PROFILE_BATCH)
    async def finalize_batch(
        self, payload: FinalizeProfileBatchInput
    ) -> ProfileReadBatchOutcomeDto:
        """Compute and persist terminal batch status & counters."""
        res = await self._profile_repo.finalize_batch(
            batch_id=payload.batch_id,
            now_utc=self._ctx.clock(),
        )
        if res.is_err:
            raise RuntimeError(res.unwrap_err().message)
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


__all__ = ["ProfileReadActivities"]

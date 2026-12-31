"""Crash-safe overdue async profile read link & command expiry reconciliation helper."""

from __future__ import annotations

from connections import ConnectionSpec
from correlation import WorkflowLink
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    MeterAssetRepositoryPort,
    ProfileReadBatch,
    ProfileReadCommand,
    ProfileReadCommandStatus,
    ProfileReadErrorCode,
    ProfileReadPolicyConfig,
    ProfileReadRepositoryPort,
)
from energy.use_cases.profile_read._publisher import publish_terminal_profile_outcome
from energy.use_cases.profile_read.contracts import ProfileReadExpirySweepOutcomeDto
from runtime.worker import RuntimeContext
from temporal.errors import raise_temporal_for_domain_error


async def execute_profile_expiry_sweep(
    *,
    ctx: RuntimeContext,
    profile_repo: ProfileReadRepositoryPort,
    asset_repo: MeterAssetRepositoryPort,
    policy: ProfileReadPolicyConfig,
    kafka_conn: ConnectionSpec | None,
    limit: int,
) -> ProfileReadExpirySweepOutcomeDto:
    """Claim overdue WAITING links first, then idempotently expire all overdue AWAITING commands."""
    now_utc = ctx.clock()
    expired_links: tuple[WorkflowLink, ...] = ()
    if ctx.workflow_link_repo is not None:
        claim_res = await ctx.workflow_link_repo.claim_expired_waiting_links(
            module_name=ENERGY_MODULE_NAME,
            now_utc=now_utc,
            limit=limit,
        )
        if claim_res.is_err:
            raise_temporal_for_domain_error(claim_res.unwrap_err())
        expired_links = claim_res.unwrap()

    commands_by_id: dict[str, ProfileReadCommand] = {}
    for link in expired_links:
        if ":" not in link.correlation_key:
            continue
        vendor, hes_job_id = link.correlation_key.split(":", 1)
        cmd = await profile_repo.get_command_by_hes_job_id(hes_vendor=vendor, hes_job_id=hes_job_id)
        if cmd is not None and not cmd.is_terminal:
            commands_by_id[cmd.id] = cmd

    # Crash-safety net: reconcile any overdue AWAITING_HES_DATA commands left behind by a
    # prior interrupted sweep after their workflow link had already been marked EXPIRED.
    for overdue in await profile_repo.list_overdue_awaiting_commands(now_utc=now_utc, limit=limit):
        if not overdue.is_terminal:
            commands_by_id.setdefault(overdue.id, overdue)

    if not commands_by_id:
        return ProfileReadExpirySweepOutcomeDto(
            claimed_count=len(expired_links), expired_published_count=0
        )

    # Batch-fetch all affected meter assets once and cache loaded batches (zero N+1 DB queries).
    assets_by_serial = await asset_repo.get_current_by_serials(
        tuple({cmd.device_id for cmd in commands_by_id.values()})
    )
    batches_by_id: dict[str, ProfileReadBatch | None] = {}
    touched_batches: set[str] = set()
    published_count = 0
    for command in commands_by_id.values():
        if command.batch_id not in batches_by_id:
            batches_by_id[command.batch_id] = await profile_repo.get_batch_by_id(command.batch_id)
        batch = batches_by_id[command.batch_id]
        if batch is None:
            continue
        asset = assets_by_serial.get(command.device_id)
        tz = (
            asset.iana_timezone
            if asset is not None and asset.iana_timezone
            else policy.iana_timezone
        )
        pub_res = await publish_terminal_profile_outcome(
            ctx=ctx,
            profile_repo=profile_repo,
            batch=batch,
            command=command,
            status=ProfileReadCommandStatus.EXPIRED,
            attempts_used=command.attempts_used,
            iana_timezone=tz,
            policy=policy,
            kafka_conn=kafka_conn,
            bronze_uri=command.bronze_uri,
            hes_vendor=command.hes_vendor,
            hes_connection_id=command.hes_connection_id,
            error_code=ProfileReadErrorCode.COMMAND_EXPIRED.value,
            error_message="HES async callback did not arrive before expiryTimestamp.",
        )
        if pub_res.is_err:
            raise_temporal_for_domain_error(pub_res.unwrap_err())
        touched_batches.add(batch.id)
        published_count += 1

    for batch_id in sorted(touched_batches):
        fin_res = await profile_repo.finalize_batch(batch_id=batch_id, now_utc=ctx.clock())
        if fin_res.is_err:
            raise_temporal_for_domain_error(fin_res.unwrap_err())

    return ProfileReadExpirySweepOutcomeDto(
        claimed_count=len(expired_links),
        expired_published_count=published_count,
    )


__all__ = ["execute_profile_expiry_sweep"]

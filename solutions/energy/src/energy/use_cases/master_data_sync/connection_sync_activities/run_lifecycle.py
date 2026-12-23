"""SyncRun state transitions and best-effort failure persistence helpers."""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
from typing import Never

import structlog

from connections import (
    ConnectionEntityConfig,
    ConnectionSpec,
    SyncRun,
    SyncRunRepositoryPort,
    SyncStrategy,
    SyncTriggerType,
)
from energy.use_cases.master_data_sync.contracts.connection_entity_sync import (
    ConnectionEntitySyncOutcomeDto,
)
from security import scrub_string_value
from temporal import raise_temporal_non_retryable_error
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)


def parse_trigger_type(raw: str) -> SyncTriggerType:
    norm = raw.strip().upper()
    for member in SyncTriggerType:
        if member.value == norm:
            return member
    return SyncTriggerType.MANUAL


def parse_sync_strategy(raw: str | None, fallback: SyncStrategy) -> SyncStrategy:
    if raw is None or not raw.strip():
        return fallback
    norm = raw.strip().upper()
    for member in SyncStrategy:
        if member.value == norm:
            return member
    return fallback


class SyncRunLifecycle:
    """Encapsulates SyncRun persistence transitions for ConnectionEntitySync."""

    def __init__(
        self,
        *,
        sync_run_repo: SyncRunRepositoryPort,
        clock: Callable[[], datetime],
    ) -> None:
        self._sync_runs = sync_run_repo
        self._clock = clock

    async def save_failed_run_best_effort(self, failed_run: SyncRun) -> None:
        save_res = await self._sync_runs.save_run(failed_run)
        if save_res.is_err:
            err = save_res.unwrap_err()
            logger.error(
                "connection_entity_sync_failed_run_persist_error",
                sync_run_id=failed_run.id,
                error_code=err.code,
                error_message=err.message,
            )

    async def fail_run_and_raise(
        self,
        run: SyncRun,
        *,
        code: str,
        message: str,
        records_fetched: int = 0,
        records_synced: int = 0,
        records_failed: int = 0,
    ) -> Never:
        failed_run = run.mark_failed(
            error_detail=f"{code}: {scrub_string_value(message)}",
            records_fetched=records_fetched,
            records_synced=records_synced,
            records_failed=records_failed,
            completed_at_utc=self._clock().astimezone(UTC),
        )
        await self.save_failed_run_best_effort(failed_run)
        raise_temporal_non_retryable_error(code=code, message=message)

    async def fail_queued_run_if_present(
        self,
        *,
        sync_run_id: str | None,
        error_detail: str,
        completed_at_utc: datetime,
    ) -> None:
        if not sync_run_id:
            return
        existing = await self._sync_runs.get_run_by_id(sync_run_id)
        if existing is None:
            return
        failed = existing.mark_failed(
            error_detail=error_detail,
            completed_at_utc=completed_at_utc,
        )
        await self.save_failed_run_best_effort(failed)

    async def start_running_sync_run(
        self,
        *,
        sync_run_id: str | None,
        wf_id: str | None,
        entity: ConnectionEntityConfig,
        trigger_type: str,
        correlation_id: str,
        effective_strategy: SyncStrategy,
        now_utc: datetime,
    ) -> SyncRun:
        lookup_run_id = sync_run_id
        deterministic_run_id: str | None = None
        if lookup_run_id is None and wf_id is not None:
            stable_suffix = hashlib.sha256(f"{wf_id}:{entity.id}".encode()).hexdigest()[:20]
            deterministic_run_id = f"ig_run_{stable_suffix}"
            lookup_run_id = deterministic_run_id
        existing_run = await self._sync_runs.get_run_by_id(lookup_run_id) if lookup_run_id else None
        if existing_run is not None:
            run = existing_run.mark_running(temporal_workflow_id=wf_id)
        else:
            queued = SyncRun.queued(
                connection_entity_id=entity.id,
                trigger_type=parse_trigger_type(trigger_type),
                correlation_id=correlation_id,
                sync_strategy=effective_strategy,
                temporal_workflow_id=wf_id,
                now_utc=now_utc,
            )
            if deterministic_run_id is not None:
                queued = replace(queued, id=deterministic_run_id)
            run = queued.mark_running(temporal_workflow_id=wf_id)
        run_save_res = await self._sync_runs.save_run(run)
        if run_save_res.is_err:
            raise_temporal_for_domain_error(run_save_res.unwrap_err())
        return run_save_res.unwrap()

    async def finalize_sync_run(
        self,
        *,
        run: SyncRun,
        connection: ConnectionSpec,
        entity: ConnectionEntityConfig,
        records_fetched: int,
        records_synced: int,
        records_failed: int,
        first_error: str | None,
        next_cursor: str | None,
    ) -> ConnectionEntitySyncOutcomeDto:
        finished_at = self._clock().astimezone(UTC)
        if records_failed > 0 and records_synced == 0:
            final_run = run.mark_failed(
                error_detail=first_error or "All fetched records failed validation.",
                records_fetched=records_fetched,
                records_synced=0,
                records_failed=records_failed,
                completed_at_utc=finished_at,
            )
        elif records_failed > 0:
            final_run = run.mark_partial(
                error_detail=first_error
                or "One or more records failed ingestion; pagination halted.",
                records_fetched=records_fetched,
                records_synced=records_synced,
                records_failed=records_failed,
                completed_at_utc=finished_at,
            )
        else:
            final_run = run.mark_completed(
                records_fetched=records_fetched,
                records_synced=records_synced,
                records_failed=0,
                completed_at_utc=finished_at,
            )
        final_save_res = await self._sync_runs.save_run(final_run)
        if final_save_res.is_err:
            err = final_save_res.unwrap_err()
            logger.error(
                "connection_entity_sync_finalize_failed",
                sync_run_id=final_run.id,
                connection_id=connection.id,
                connection_entity_id=entity.id,
                error_code=err.code,
                error_message=err.message,
            )
            raise_temporal_for_domain_error(err)

        logger.info(
            "connection_entity_sync_completed",
            sync_run_id=final_run.id,
            connection_id=connection.id,
            connection_entity_id=entity.id,
            entity_type=entity.canonical_entity_type,
            status=final_run.status.value,
            records_fetched=records_fetched,
            records_synced=records_synced,
            records_failed=records_failed,
        )
        return ConnectionEntitySyncOutcomeDto(
            sync_run_id=final_run.id,
            connection_id=connection.id,
            connection_entity_id=entity.id,
            status=final_run.status.value,
            records_fetched=records_fetched,
            records_synced=records_synced,
            records_failed=records_failed,
            next_cursor=next_cursor,
            error_detail=final_run.error_detail,
        )

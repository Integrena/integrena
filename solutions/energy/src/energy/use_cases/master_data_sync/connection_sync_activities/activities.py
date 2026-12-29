"""Thin Temporal activity entrypoint for Connection Entity Sync (scheduled & manual pull)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime

from temporalio import activity

from audit import RawEventAuditRepositoryPort
from connections import (
    ConnectionRepositoryPort,
    EntityDiscoveryPort,
    SyncRunRepositoryPort,
    SyncStrategy,
)
from energy.mappers.ingestors import EntityRecordIngestorRegistry
from energy.use_cases.master_data_sync.connection_sync_activities._batch_ingestor import (
    SyncBatchTotals,
)
from energy.use_cases.master_data_sync.connection_sync_activities.ingestor_runner import (
    execute_pull_sync,
)
from energy.use_cases.master_data_sync.connection_sync_activities.run_lifecycle import (
    SyncRunLifecycle,
    parse_sync_strategy,
)
from energy.use_cases.master_data_sync.contracts.connection_entity_sync import (
    ConnectionEntitySyncInput,
    ConnectionEntitySyncOutcomeDto,
)
from http_client import OAuth2TokenManagerPort
from secret_store import SecretProviderPort
from seedwork import utc_now
from storage import ObjectStoragePort
from strace import TraceRecordLinkRepositoryPort, TraceRepositoryPort
from temporal import ActivityQueueTarget, activity_tier, raise_temporal_non_retryable_error

MAX_SYNC_PAGES_PER_RUN = 20


class ConnectionEntitySyncActivities:
    """Dependency-injected Temporal activity handler for ``energy.ConnectionEntitySyncWorkflow``."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort,
        sync_run_repo: SyncRunRepositoryPort,
        discovery_connector: EntityDiscoveryPort,
        ingestor_registry: EntityRecordIngestorRegistry,
        raw_event_repo: RawEventAuditRepositoryPort | None = None,
        object_storage: ObjectStoragePort | None = None,
        secret_provider: SecretProviderPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = False,
        max_pages_per_run: int = MAX_SYNC_PAGES_PER_RUN,
        clock: Callable[[], datetime] = utc_now,
        trace_repo: TraceRepositoryPort | None = None,
        trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None,
    ) -> None:
        self._connections = connection_repo
        self._sync_runs = sync_run_repo
        self._discovery = discovery_connector
        self._ingestors = ingestor_registry
        self._raw_events = raw_event_repo
        self._object_storage = object_storage
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured
        self._max_pages_per_run = max(1, max_pages_per_run)
        self._clock = clock
        self._trace_record_links = trace_record_link_repo
        self._lifecycle = SyncRunLifecycle(
            sync_run_repo=sync_run_repo,
            clock=clock,
            trace_repo=trace_repo,
        )

    @activity_tier((ActivityQueueTarget.DEFAULT, ActivityQueueTarget.EGRESS))
    @activity.defn(name="energy.execute_connection_entity_sync")
    async def execute_connection_entity_sync(
        self, cmd: ConnectionEntitySyncInput
    ) -> ConnectionEntitySyncOutcomeDto:
        """Fetch or ingest records for a configured connection entity and persist SyncRun."""
        now = self._clock().astimezone(UTC)
        connection = await self._connections.get_by_id(cmd.connection_id)
        if connection is None:
            msg = f"Connection '{cmd.connection_id}' was not found."
            await self._lifecycle.fail_queued_run_if_present(
                sync_run_id=cmd.sync_run_id,
                error_detail=f"CONNECTION_NOT_FOUND: {msg}",
                completed_at_utc=now,
            )
            raise_temporal_non_retryable_error(code="CONNECTION_NOT_FOUND", message=msg)

        entity = await self._connections.get_entity_by_id(cmd.connection_entity_id)
        if entity is None or entity.connection_id != connection.id:
            msg = (
                f"Connection entity '{cmd.connection_entity_id}' was not found on "
                f"connection '{cmd.connection_id}'."
            )
            await self._lifecycle.fail_queued_run_if_present(
                sync_run_id=cmd.sync_run_id,
                error_detail=f"CONNECTION_ENTITY_NOT_FOUND: {msg}",
                completed_at_utc=now,
            )
            raise_temporal_non_retryable_error(code="CONNECTION_ENTITY_NOT_FOUND", message=msg)

        ingestor = self._ingestors.resolve(entity.canonical_entity_type)
        if ingestor is None:
            msg = (
                f"No record ingestor registered for canonical entity type "
                f"'{entity.canonical_entity_type}'."
            )
            await self._lifecycle.fail_queued_run_if_present(
                sync_run_id=cmd.sync_run_id,
                error_detail=f"UNSUPPORTED_SYNC_ENTITY_TYPE: {msg}",
                completed_at_utc=now,
            )
            raise_temporal_non_retryable_error(code="UNSUPPORTED_SYNC_ENTITY_TYPE", message=msg)

        in_act = activity.in_activity()
        wf_id = activity.info().workflow_id if in_act else None
        wf_run_id = activity.info().workflow_run_id if in_act else None
        effective_strategy = parse_sync_strategy(cmd.sync_strategy, entity.sync_strategy)
        run = await self._lifecycle.start_running_sync_run(
            sync_run_id=cmd.sync_run_id,
            wf_id=wf_id,
            wf_run_id=wf_run_id,
            connection=connection,
            entity=entity,
            trigger_type=cmd.trigger_type,
            correlation_id=cmd.correlation_id,
            effective_strategy=effective_strategy,
            now_utc=now,
            trace_id=cmd.trace_id,
            is_continuation=cmd.is_continuation,
        )

        if cmd.is_continuation:
            starting_cursor = cmd.cursor
        elif effective_strategy is SyncStrategy.FULL_REFRESH:
            starting_cursor = None
        else:
            starting_cursor = cmd.cursor if cmd.cursor is not None else entity.checkpoint_cursor

        totals = SyncBatchTotals(
            records_fetched=cmd.prior_records_fetched,
            records_synced=cmd.prior_records_synced,
            records_failed=cmd.prior_records_failed,
            first_error=cmd.prior_first_error,
            next_cursor=starting_cursor,
        )

        pull_res = await execute_pull_sync(
            cmd=cmd,
            run=run,
            connection=connection,
            entity=entity,
            ingestor=ingestor,
            connection_repo=self._connections,
            discovery_connector=self._discovery,
            raw_event_repo=self._raw_events,
            object_storage=self._object_storage,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_configured=self._mtls_configured,
            max_pages_per_run=self._max_pages_per_run,
            lifecycle=self._lifecycle,
            totals=totals,
            now_utc=now,
            clock=self._clock,
            trace_record_link_repo=self._trace_record_links,
        )
        if pull_res.early_failure is not None:
            return pull_res.early_failure
        if pull_res.has_more:
            return await self._lifecycle.save_running_progress(
                run=run,
                connection=connection,
                entity=entity,
                records_fetched=totals.records_fetched,
                records_synced=totals.records_synced,
                records_failed=totals.records_failed,
                next_cursor=totals.next_cursor,
            )

        return await self._lifecycle.finalize_sync_run(
            run=run,
            connection=connection,
            entity=entity,
            records_fetched=totals.records_fetched,
            records_synced=totals.records_synced,
            records_failed=totals.records_failed,
            first_error=totals.first_error,
            next_cursor=totals.next_cursor,
        )

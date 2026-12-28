"""Declarative activity and direct-ingest stream handler factories for outage_detection."""

from __future__ import annotations

from energy.data.repositories import (
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterEventRepository,
)
from energy.use_cases.outage_detection.escalation_activities import OutageEscalationActivities
from energy.use_cases.outage_detection.oms_publisher import ConnectionBackedOmsPublisher
from energy.use_cases.outage_detection.stream_ingestion import OutageTelemetryStreamHandler
from pubsub import BatchMessageHandler
from runtime.worker import RuntimeContext


def _build_oms_publisher(context: RuntimeContext) -> ConnectionBackedOmsPublisher:
    return ConnectionBackedOmsPublisher(
        connection_repo=context.connection_repo,
        http_client=context.http_client,
        delivery_executor=context.delivery_executor,
        secret_provider=context.secret_provider,
        oauth2_token_manager=context.oauth2_token_manager,
        mtls_configured=context.mtls_configured,
    )


def build_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble scheduled feeder escalation Temporal activities (Track B)."""
    meter_event_repo = DatabaseProviderMeterEventRepository(context.db_provider)
    return (
        OutageEscalationActivities(
            meter_event_repo=meter_event_repo,
            oms_publisher=_build_oms_publisher(context),
        ),
    )


def build_outage_stream_handler(context: RuntimeContext) -> BatchMessageHandler:
    """Assemble direct-ingest Kafka micro-batch handler for real-time outage telemetry (Track A)."""
    db = context.db_provider
    handler = OutageTelemetryStreamHandler(
        meter_asset_repo=DatabaseProviderMeterAssetRepository(db),
        meter_event_repo=DatabaseProviderMeterEventRepository(db),
        oms_publisher=_build_oms_publisher(context),
        raw_event_repo=context.raw_event_repo,
        object_storage=context.object_storage,
        trace_repo=context.trace_repo,
        trace_record_link_repo=context.trace_record_link_repo,
        clock=context.clock,
    )
    return handler.handle_batch


__all__ = ["build_activities", "build_outage_stream_handler"]

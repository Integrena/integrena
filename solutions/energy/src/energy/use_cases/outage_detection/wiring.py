"""Declarative activity factory for the outage_detection vertical slice."""

from __future__ import annotations

from energy.data.repositories import (
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterEventRepository,
)
from energy.use_cases.outage_detection.batch_activities import OutageBatchActivities
from energy.use_cases.outage_detection.escalation_activities import OutageEscalationActivities
from energy.use_cases.outage_detection.oms_publisher import ConnectionBackedOmsPublisher
from runtime.worker import RuntimeContext


def build_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble outage ingestion & feeder escalation activities."""
    db = context.db_provider
    meter_asset_repo = DatabaseProviderMeterAssetRepository(db)
    meter_event_repo = DatabaseProviderMeterEventRepository(db)
    oms_publisher = ConnectionBackedOmsPublisher(
        connection_repo=context.connection_repo,
        http_client=context.http_client,
        delivery_executor=context.delivery_executor,
        secret_provider=context.secret_provider,
        oauth2_token_manager=context.oauth2_token_manager,
        mtls_configured=context.mtls_configured,
    )
    return (
        OutageEscalationActivities(meter_event_repo=meter_event_repo, oms_publisher=oms_publisher),
        OutageBatchActivities(
            meter_asset_repo=meter_asset_repo,
            meter_event_repo=meter_event_repo,
            oms_publisher=oms_publisher,
            raw_event_repo=context.raw_event_repo,
            object_storage=context.object_storage,
        ),
    )


__all__ = ["build_activities"]

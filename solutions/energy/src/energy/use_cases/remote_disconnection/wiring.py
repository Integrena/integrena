"""Declarative activity factory for the remote_disconnection vertical slice."""

from __future__ import annotations

from calendars.adapters import DatabaseProviderCalendarRepository
from energy.data.repositories import (
    DatabaseProviderConsumerRepository,
    DatabaseProviderDeviceCommandRepository,
    DatabaseProviderDisconnectPolicyRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterEventRepository,
    DatabaseProviderMeterHesBindingRepository,
    DatabaseProviderServicePointRepository,
)
from energy.use_cases.remote_disconnection.activities import RemoteDisconnectActivities
from energy.use_cases.remote_disconnection.dispatchers import (
    ConnectionRoutedHesCommandAdapter,
    KafkaHesDeviceCommandAdapter,
    MdmCommandCallbackAdapter,
    RestCisBillingAdapter,
    RestHesDeviceCommandAdapter,
)
from runtime.worker import RuntimeContext


def build_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble remote disconnect activities & outbound dispatchers."""
    db = context.db_provider
    hes_command_adapter = ConnectionRoutedHesCommandAdapter(
        connection_repo=context.connection_repo,
        rest_adapter=RestHesDeviceCommandAdapter(
            http_client=context.http_client,
            delivery_executor=context.delivery_executor,
            secret_provider=context.secret_provider,
            oauth2_token_manager=context.oauth2_token_manager,
            mtls_configured=context.mtls_configured,
        ),
        kafka_adapter=KafkaHesDeviceCommandAdapter(
            publisher=context.message_publisher,
            delivery_executor=context.delivery_executor,
        ),
    )
    cis_billing_adapter = RestCisBillingAdapter(
        connection_repo=context.connection_repo,
        http_client=context.http_client,
        secret_provider=context.secret_provider,
        oauth2_token_manager=context.oauth2_token_manager,
        mtls_configured=context.mtls_configured,
    )
    mdm_callback_adapter = MdmCommandCallbackAdapter(
        connection_repo=context.connection_repo,
        http_client=context.http_client,
        kafka_publisher=context.message_publisher,
        delivery_executor=context.delivery_executor,
        secret_provider=context.secret_provider,
        oauth2_token_manager=context.oauth2_token_manager,
        mtls_configured=context.mtls_configured,
    )
    return (
        RemoteDisconnectActivities(
            policy_repo=DatabaseProviderDisconnectPolicyRepository(db),
            calendar_repo=DatabaseProviderCalendarRepository(db),
            command_repo=DatabaseProviderDeviceCommandRepository(db),
            raw_event_repo=context.raw_event_repo,
            object_storage=context.object_storage,
            meter_asset_repo=DatabaseProviderMeterAssetRepository(db),
            meter_hes_binding_repo=DatabaseProviderMeterHesBindingRepository(db),
            service_point_repo=DatabaseProviderServicePointRepository(db),
            consumer_repo=DatabaseProviderConsumerRepository(db),
            meter_event_repo=DatabaseProviderMeterEventRepository(db),
            hes_command_port=hes_command_adapter,
            cis_billing_port=cis_billing_adapter,
            mdm_callback_port=mdm_callback_adapter,
            correlation_repo=context.correlation_repo,
        ),
    )


__all__ = ["build_activities"]

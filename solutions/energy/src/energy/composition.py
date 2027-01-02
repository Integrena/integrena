"""Single Energy Solution Composition Root wiring repositories & Root-2 connectors into use cases."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from types import MappingProxyType

from calendars.adapters import DatabaseProviderCalendarRepository
from connectors.apps.sap_isu.entities.billing_status import CisBillingStatusClient
from connectors.apps.zonos.entities.profiles import ZONOS_VENDOR_KEY, ZonosProfileClient
from connectors.runtime.command_router import ConnectionRoutedCommandTransport
from connectors.runtime.command_transport import (
    KafkaCommandTransport,
    RestCommandTransport,
)
from connectors.runtime.erp_registry import build_erp_registry_from_manifest
from connectors.runtime.manifest_loader import load_optional_connector_manifest
from connectors.runtime.result_delivery import OutboundResultDeliveryTransport
from connectors.runtime.webhook_push import ConnectionBackedWebhookPushTransport
from correlation import (
    ExpiredCorrelationHandlerFn,
    WorkflowLink,
    dispatch_expired_links_by_workflow_type,
)
from energy.data.repositories import (
    DatabaseProviderBatchManifestRepository,
    DatabaseProviderConsumerRepository,
    DatabaseProviderDeviceCommandRepository,
    DatabaseProviderDisconnectPolicyRepository,
    DatabaseProviderExtractionJobRepository,
    DatabaseProviderGridTopologyRepository,
    DatabaseProviderMeterAssetRepository,
    DatabaseProviderMeterEventRepository,
    DatabaseProviderMeterHesBindingRepository,
    DatabaseProviderObisCatalogRepository,
    DatabaseProviderPremiseRepository,
    DatabaseProviderProfileReadRepository,
    DatabaseProviderServiceOrderRepository,
    DatabaseProviderServicePointRepository,
    DatabaseProviderWorkOrderRepository,
)
from energy.domain.catalog import (
    ENERGY_HES_COMMANDS_TOPIC_PREFIX,
    ENERGY_OMS_DEFAULT_VENDOR,
    ENERGY_OMS_INCIDENTS_PATH,
    ENERGY_OMS_PATH_CONFIG_KEY,
    ENERGY_OMS_VENDOR_PATHS,
    PROFILE_READ_INBOUND_RESPONSE_WORKFLOWS,
    EnergyWorkflowType,
)
from energy.domain.models import EnergyConnectionCategory
from energy.mappers.ingestors import build_default_entity_ingestor_registry
from energy.mappers.zonos.profile_mapper import build_hes_profile_payload_mappers
from energy.use_cases.bulk_ami_extract.activities import MdmExtractActivities
from energy.use_cases.bulk_ami_extract.response import handle_expired_extract_links
from energy.use_cases.outage_detection.activities import OutageEscalationActivities
from energy.use_cases.profile_read.activities import ProfileReadActivities
from energy.use_cases.profile_read.response import handle_expired_profile_links
from energy.use_cases.remote_disconnection.activities import RemoteDisconnectActivities
from energy.use_cases.remote_disconnection.response import handle_expired_disconnect_links
from energy.use_cases.replay.activities import ReplayActivities
from ingress import InboundBindingConfig
from runtime.worker import RuntimeContext


def _build_oms_transport(context: RuntimeContext) -> ConnectionBackedWebhookPushTransport:
    return ConnectionBackedWebhookPushTransport(
        connection_repo=context.connection_repo,
        http_client=context.http_client,
        delivery_executor=context.delivery_executor,
        connection_category=EnergyConnectionCategory.OMS.value,
        default_target_system=ENERGY_OMS_DEFAULT_VENDOR,
        default_path=ENERGY_OMS_INCIDENTS_PATH,
        path_config_key=ENERGY_OMS_PATH_CONFIG_KEY,
        vendor_paths=ENERGY_OMS_VENDOR_PATHS,
        error_code_prefix="OMS",
        target_label="OMS",
        fallback_ack_prefix="oms",
        secret_provider=context.secret_provider,
        oauth2_token_manager=context.oauth2_token_manager,
        mtls_configured=context.mtls_configured,
    )


def _build_outage_activities_instance(context: RuntimeContext) -> OutageEscalationActivities:
    db = context.db_provider
    return OutageEscalationActivities(
        meter_event_repo=DatabaseProviderMeterEventRepository(db),
        oms_transport=_build_oms_transport(context),
        meter_asset_repo=DatabaseProviderMeterAssetRepository(db),
        clock=context.clock,
    )


def build_outage_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble scheduled feeder escalation Temporal activities."""
    return (_build_outage_activities_instance(context),)


def build_outage_inbound_binding(context: RuntimeContext) -> InboundBindingConfig:
    """Assemble the Platform InboundBindingConfig for real-time Last-Gasp outage telemetry."""
    return _build_outage_activities_instance(context).build_inbound_binding()


def _build_remote_disconnect_activities_instance(
    context: RuntimeContext,
) -> RemoteDisconnectActivities:
    db = context.db_provider
    hes_transport = ConnectionRoutedCommandTransport(
        connection_repo=context.connection_repo,
        rest_transport=RestCommandTransport(
            http_client=context.http_client,
            delivery_executor=context.delivery_executor,
            secret_provider=context.secret_provider,
            oauth2_token_manager=context.oauth2_token_manager,
            mtls_configured=context.mtls_configured,
        ),
        kafka_transport=KafkaCommandTransport(
            publisher=context.message_publisher,
            delivery_executor=context.delivery_executor,
            default_topic_prefix=ENERGY_HES_COMMANDS_TOPIC_PREFIX,
        ),
        connection_category=EnergyConnectionCategory.HES.value,
    )
    cis_client = CisBillingStatusClient(
        connection_repo=context.connection_repo,
        http_client=context.http_client,
        secret_provider=context.secret_provider,
        oauth2_token_manager=context.oauth2_token_manager,
        mtls_configured=context.mtls_configured,
    )
    mdm_transport = OutboundResultDeliveryTransport(
        connection_repo=context.connection_repo,
        http_client=context.http_client,
        kafka_publisher=context.message_publisher,
        delivery_executor=context.delivery_executor,
        secret_provider=context.secret_provider,
        oauth2_token_manager=context.oauth2_token_manager,
        mtls_configured=context.mtls_configured,
    )
    return RemoteDisconnectActivities(
        ctx=context,
        command_repo=DatabaseProviderDeviceCommandRepository(db),
        policy_repo=DatabaseProviderDisconnectPolicyRepository(db),
        calendar_repo=DatabaseProviderCalendarRepository(db),
        meter_asset_repo=DatabaseProviderMeterAssetRepository(db),
        service_point_repo=DatabaseProviderServicePointRepository(db),
        consumer_repo=DatabaseProviderConsumerRepository(db),
        meter_event_repo=DatabaseProviderMeterEventRepository(db),
        meter_hes_binding_repo=DatabaseProviderMeterHesBindingRepository(db),
        cis_billing_client=cis_client,
        hes_command_transport=hes_transport,
        mdm_result_transport=mdm_transport,
        raw_event_repo=context.raw_event_repo,
        object_storage=context.object_storage,
        correlation_repo=context.correlation_repo,
        workflow_link_repo=context.workflow_link_repo,
        trace_record_link_repo=context.trace_record_link_repo,
        clock=context.clock,
    )


def build_remote_disconnect_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble remote disconnect activities backed by Root-2 HES/CIS/MDM connectors."""
    return (_build_remote_disconnect_activities_instance(context),)


def build_remote_disconnect_inbound_binding(context: RuntimeContext) -> InboundBindingConfig:
    """Assemble the Platform InboundBindingConfig for async HES disconnect callbacks."""
    return _build_remote_disconnect_activities_instance(context).build_inbound_binding()


def build_bulk_ami_extract_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble bulk AMI extraction & MDM Silver egress activities."""
    db = context.db_provider
    loaded = load_optional_connector_manifest(
        context.connector_manifest_path,
        http_client=context.http_client,
        soap_client=context.soap_client,
        claim_check_router=context.claim_check_router,
        delivery_executor=context.delivery_executor,
    )
    return (
        MdmExtractActivities(
            hes_binding_repo=DatabaseProviderMeterHesBindingRepository(db),
            extraction_job_repo=DatabaseProviderExtractionJobRepository(db),
            hes_registry=loaded.hes_registry,
            object_storage=context.object_storage,
            mdm_registry=loaded.mdm_registry,
            max_decoded_table_bytes=context.settings.vee_max_decoded_table_bytes,
            trace_record_link_repo=context.trace_record_link_repo,
            workflow_link_repo=context.workflow_link_repo,
            batch_manifest_repo=DatabaseProviderBatchManifestRepository(db),
            clock=context.clock,
        ),
    )


def build_replay_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble universal surgical replay activities across MDM, ERP, OMS, HES, and RawEvent."""
    db = context.db_provider
    loaded = load_optional_connector_manifest(
        context.connector_manifest_path,
        http_client=context.http_client,
        soap_client=context.soap_client,
        claim_check_router=context.claim_check_router,
        delivery_executor=context.delivery_executor,
    )
    meter_asset_repo = DatabaseProviderMeterAssetRepository(db)
    hes_binding_repo = DatabaseProviderMeterHesBindingRepository(db)
    service_order_repo = DatabaseProviderServiceOrderRepository(db)
    work_order_repo = DatabaseProviderWorkOrderRepository(db)
    ingestors = context.entity_ingestors or build_default_entity_ingestor_registry(
        consumer_repo=DatabaseProviderConsumerRepository(db),
        premise_repo=DatabaseProviderPremiseRepository(db),
        service_point_repo=DatabaseProviderServicePointRepository(db),
        meter_asset_repo=meter_asset_repo,
        hes_binding_repo=hes_binding_repo,
        grid_topology_repo=DatabaseProviderGridTopologyRepository(db),
        service_order_repo=service_order_repo,
        work_order_repo=work_order_repo,
    )
    erp_registry = build_erp_registry_from_manifest(
        connector_manifest_path=context.connector_manifest_path,
        http_client=context.http_client,
        soap_client=context.soap_client,
        claim_check_router=context.claim_check_router,
        delivery_executor=context.delivery_executor,
        gem_repo=context.gem_repo,
    )
    return (
        ReplayActivities(
            extraction_job_repo=DatabaseProviderExtractionJobRepository(db),
            object_storage=context.object_storage,
            batch_manifest_repo=DatabaseProviderBatchManifestRepository(db),
            meter_asset_repo=meter_asset_repo,
            hes_binding_repo=hes_binding_repo,
            delivery_ledger_repo=context.delivery_ledger_repo,
            service_order_repo=service_order_repo,
            work_order_repo=work_order_repo,
            hes_registry=loaded.hes_registry,
            mdm_registry=loaded.mdm_registry,
            erp_registry=erp_registry,
            connection_repo=context.connection_repo,
            http_client=context.http_client,
            delivery_executor=context.delivery_executor,
            secret_provider=context.secret_provider,
            oauth2_token_manager=context.oauth2_token_manager,
            mtls_configured=context.mtls_configured,
            raw_event_repo=context.raw_event_repo,
            ingestor_registry=ingestors,
            max_decoded_table_bytes=context.settings.vee_max_decoded_table_bytes,
            clock=context.clock,
        ),
    )


def _build_profile_read_activities_instance(context: RuntimeContext) -> ProfileReadActivities:
    db = context.db_provider
    return ProfileReadActivities(
        ctx=context,
        profile_repo=DatabaseProviderProfileReadRepository(db),
        meter_asset_repo=DatabaseProviderMeterAssetRepository(db),
        meter_hes_binding_repo=DatabaseProviderMeterHesBindingRepository(db),
        obis_catalog_repo=DatabaseProviderObisCatalogRepository(db),
        profile_clients=MappingProxyType(
            {ZONOS_VENDOR_KEY: ZonosProfileClient(http_client=context.http_client)}
        ),
        payload_mappers=build_hes_profile_payload_mappers(),
    )


def build_profile_read_activities(context: RuntimeContext) -> tuple[object, ...]:
    """Assemble ProfileReadActivities for Temporal worker."""
    return (_build_profile_read_activities_instance(context),)


def build_profile_read_inbound_binding(context: RuntimeContext) -> InboundBindingConfig:
    """Assemble the Platform InboundBindingConfig reused across Webhook, Kafka, API, SFTP."""
    return _build_profile_read_activities_instance(context).build_inbound_binding()


async def route_expired_energy_links(
    *,
    links: Sequence[WorkflowLink],
    now_utc: datetime,
    handle_profile_links: Callable[[Sequence[WorkflowLink], datetime], Awaitable[int]],
    handle_disconnect_links: Callable[[Sequence[WorkflowLink], datetime], Awaitable[int]],
    handle_extract_links: Callable[[Sequence[WorkflowLink], datetime], Awaitable[int]]
    | None = None,
) -> int:
    """Partition overdue Energy WorkflowLinks by child_workflow_type via Root-1 dispatcher."""
    handlers: dict[str, ExpiredCorrelationHandlerFn] = {
        wf_type: handle_profile_links for wf_type in PROFILE_READ_INBOUND_RESPONSE_WORKFLOWS
    }
    handlers[EnergyWorkflowType.REMOTE_DISCONNECT_RESPONSE.value] = handle_disconnect_links
    if handle_extract_links is not None:
        handlers[EnergyWorkflowType.MDM_HES_EXTRACT_RESPONSE.value] = handle_extract_links
    return await dispatch_expired_links_by_workflow_type(
        links=links,
        now_utc=now_utc,
        handlers_by_child_workflow_type=handlers,
    )


def build_energy_expiry_handler(context: RuntimeContext) -> ExpiredCorrelationHandlerFn:
    """Route overdue Energy WorkflowLinks by child_workflow_type across Energy use cases."""
    db = context.db_provider
    profile_repo = DatabaseProviderProfileReadRepository(db)
    meter_asset_repo = DatabaseProviderMeterAssetRepository(db)
    disconnect_activities = _build_remote_disconnect_activities_instance(context)
    extraction_job_repo = DatabaseProviderExtractionJobRepository(db)
    batch_manifest_repo = DatabaseProviderBatchManifestRepository(db)
    loaded = load_optional_connector_manifest(
        context.connector_manifest_path,
        http_client=context.http_client,
        soap_client=context.soap_client,
        claim_check_router=context.claim_check_router,
        delivery_executor=context.delivery_executor,
    )

    async def _handle_profile(expired_links: Sequence[WorkflowLink], now_utc: datetime) -> int:
        return await handle_expired_profile_links(
            ctx=context,
            profile_repo=profile_repo,
            meter_asset_repo=meter_asset_repo,
            expired_links=expired_links,
            now_utc=now_utc,
        )

    async def _handle_disconnect(expired_links: Sequence[WorkflowLink], now_utc: datetime) -> int:
        return await handle_expired_disconnect_links(
            activities=disconnect_activities,
            expired_links=expired_links,
            now_utc=now_utc,
        )

    async def _handle_extract(expired_links: Sequence[WorkflowLink], now_utc: datetime) -> int:
        return await handle_expired_extract_links(
            extraction_job_repo=extraction_job_repo,
            batch_manifest_repo=batch_manifest_repo,
            mdm_registry=loaded.mdm_registry,
            object_storage=context.object_storage,
            max_decoded_table_bytes=context.settings.vee_max_decoded_table_bytes,
            expired_links=expired_links,
            now_utc=now_utc,
            clock=context.clock,
            trace_record_link_repo=context.trace_record_link_repo,
        )

    async def _handle(links: Sequence[WorkflowLink], now_utc: datetime) -> int:
        return await route_expired_energy_links(
            links=links,
            now_utc=now_utc,
            handle_profile_links=_handle_profile,
            handle_disconnect_links=_handle_disconnect,
            handle_extract_links=_handle_extract,
        )

    return _handle


__all__ = [
    "build_bulk_ami_extract_activities",
    "build_energy_expiry_handler",
    "build_outage_activities",
    "build_outage_inbound_binding",
    "build_profile_read_activities",
    "build_profile_read_inbound_binding",
    "build_remote_disconnect_activities",
    "build_remote_disconnect_inbound_binding",
    "build_replay_activities",
    "route_expired_energy_links",
]

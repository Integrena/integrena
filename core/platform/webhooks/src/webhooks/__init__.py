"""Platform Webhooks capability: unified inbound gateway endpoints & multiplexed event routes."""

from webhooks.adapters import (
    DatabaseProviderWebhookEndpointRepository,
    SqlAlchemyWebhookEndpointRepository,
    webhook_endpoint_to_domain,
    webhook_endpoint_to_record,
    webhook_route_to_domain,
    webhook_route_to_record,
)
from webhooks.data_ingress import (
    DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE,
    DATA_WEBHOOK_ENVELOPE_SCHEMA_VERSION,
    DATA_WEBHOOK_EVENT_TYPE,
    INLINE_WEBHOOK_KAFKA_MAX_BYTES,
    DataWebhookEnvelope,
    DataWebhookIngressPort,
    DataWebhookReceipt,
    extract_webhook_partition_key,
)
from webhooks.domain import (
    BODY_EVENT_CANDIDATES,
    HEADER_EVENT_CANDIDATES,
    QUERY_EVENT_CANDIDATES,
    PayloadSemantic,
    VerificationStrategy,
    WebhookDispatchMode,
    WebhookEndpoint,
    WebhookEventRoute,
    WebhookIdPrefix,
    resolve_event_discriminator,
)
from webhooks.models import WebhookEndpointRecord, WebhookEventRouteRecord
from webhooks.ports import (
    WebhookEndpointRepositoryPort,
    WebhookIngressDirectoryPort,
    WebhookTenantBindingDto,
)

__all__ = [
    "BODY_EVENT_CANDIDATES",
    "DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE",
    "DATA_WEBHOOK_ENVELOPE_SCHEMA_VERSION",
    "DATA_WEBHOOK_EVENT_TYPE",
    "HEADER_EVENT_CANDIDATES",
    "INLINE_WEBHOOK_KAFKA_MAX_BYTES",
    "QUERY_EVENT_CANDIDATES",
    "DataWebhookEnvelope",
    "DataWebhookIngressPort",
    "DataWebhookReceipt",
    "DatabaseProviderWebhookEndpointRepository",
    "PayloadSemantic",
    "SqlAlchemyWebhookEndpointRepository",
    "VerificationStrategy",
    "WebhookDispatchMode",
    "WebhookEndpoint",
    "WebhookEndpointRecord",
    "WebhookEndpointRepositoryPort",
    "WebhookEventRoute",
    "WebhookEventRouteRecord",
    "WebhookIdPrefix",
    "WebhookIngressDirectoryPort",
    "WebhookTenantBindingDto",
    "extract_webhook_partition_key",
    "resolve_event_discriminator",
    "webhook_endpoint_to_domain",
    "webhook_endpoint_to_record",
    "webhook_route_to_domain",
    "webhook_route_to_record",
]

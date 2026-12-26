"""Shared wire-facade transport, discovery, HTTP helper, and webhook primitives."""

from gridtwin.systems.common.asgi_transport import AsgiHttpClientAdapter
from gridtwin.systems.common.discovery_routes import (
    BoundedRingBuffer,
    OAuthTokenState,
    attach_component_health_route,
    attach_entity_discovery_routes,
)
from gridtwin.systems.common.http_helpers import (
    IdempotencyReservation,
    IdempotencyTracker,
    evaluate_rest_chaos_response,
    parse_iso_utc,
    parse_json_object,
    parse_non_negative_int,
    parse_optional_str,
    parse_optional_str_list,
    validate_bronze_prefix,
    validate_safe_key_segment,
)
from gridtwin.systems.common.ports import (
    ExtractionTriggerPort,
    ExtractionTriggerReceipt,
    OutageBusPublisherPort,
    OutageBusPublishReceipt,
    UtilitySimulatorComponentPort,
    WebhookDeliveryReceipt,
    WebhookTransportPort,
)
from gridtwin.systems.common.webhook_dispatcher import SignedWebhookDispatcher

__all__ = [
    "AsgiHttpClientAdapter",
    "BoundedRingBuffer",
    "ExtractionTriggerPort",
    "ExtractionTriggerReceipt",
    "IdempotencyReservation",
    "IdempotencyTracker",
    "OAuthTokenState",
    "OutageBusPublishReceipt",
    "OutageBusPublisherPort",
    "SignedWebhookDispatcher",
    "UtilitySimulatorComponentPort",
    "WebhookDeliveryReceipt",
    "WebhookTransportPort",
    "attach_component_health_route",
    "attach_entity_discovery_routes",
    "evaluate_rest_chaos_response",
    "parse_iso_utc",
    "parse_json_object",
    "parse_non_negative_int",
    "parse_optional_str",
    "parse_optional_str_list",
    "validate_bronze_prefix",
    "validate_safe_key_segment",
]

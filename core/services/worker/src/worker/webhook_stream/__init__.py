"""Platform-owned Open-Closed Kafka-first micro-batch consumer for DATA webhooks."""

from worker.webhook_stream.coalescer import (
    CoalescedRecordItem,
    CoalesceResult,
    coalesce_and_sort_records,
    extract_natural_key,
    extract_record_timestamp_epoch,
)
from worker.webhook_stream.handler import (
    PLATFORM_WEBHOOK_DATA_CONSUMER_GROUP,
    PLATFORM_WEBHOOK_DATA_TRIGGER_NAME,
    WebhookDataStreamHandler,
    build_platform_webhook_data_handler,
    build_platform_webhook_data_trigger,
)

__all__ = [
    "PLATFORM_WEBHOOK_DATA_CONSUMER_GROUP",
    "PLATFORM_WEBHOOK_DATA_TRIGGER_NAME",
    "CoalesceResult",
    "CoalescedRecordItem",
    "WebhookDataStreamHandler",
    "build_platform_webhook_data_handler",
    "build_platform_webhook_data_trigger",
    "coalesce_and_sort_records",
    "extract_natural_key",
    "extract_record_timestamp_epoch",
]

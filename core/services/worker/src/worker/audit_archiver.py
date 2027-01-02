"""Built-in Root-1 DIRECT_INGEST worker trigger for background .igb audit bundle compaction."""

from __future__ import annotations

from audit.stream_archive.archiver import StreamAuditArchiverHandler
from pubsub import BatchMessageHandler, audit_payloads_topic_for
from runtime import CallableRef, StreamTriggerSpec
from runtime.worker import RuntimeContext
from temporal import StreamDispatchMode

PLATFORM_AUDIT_ARCHIVER_TRIGGER_NAME = "platform_stream_audit_archiver"
PLATFORM_AUDIT_ARCHIVER_CONSUMER_GROUP = "integrena-stream-audit-archiver"
DEFAULT_AUDIT_ARCHIVER_MAX_BATCH_SIZE = 5_000
DEFAULT_AUDIT_ARCHIVER_MAX_BATCH_BYTES = 32 * 1024 * 1024  # 32 MiB packed .igb ceiling
DEFAULT_AUDIT_ARCHIVER_WAIT_MS = 1_000


def build_platform_audit_archiver_trigger(*, app_slug: str | None = None) -> StreamTriggerSpec:
    """Build the canonical platform DIRECT_INGEST trigger compacting internal audit tap frames."""
    topic = audit_payloads_topic_for(app_slug)
    clean_app = (app_slug or "").strip().lower()
    group_id = (
        f"{PLATFORM_AUDIT_ARCHIVER_CONSUMER_GROUP}-{clean_app}"
        if clean_app and clean_app != "platform"
        else PLATFORM_AUDIT_ARCHIVER_CONSUMER_GROUP
    )
    return StreamTriggerSpec(
        trigger_name=PLATFORM_AUDIT_ARCHIVER_TRIGGER_NAME,
        topic=topic,
        consumer_group=group_id,
        dispatch_mode=StreamDispatchMode.DIRECT_INGEST,
        direct_handler_factory=CallableRef(
            "worker.audit_archiver", "build_platform_audit_archiver_handler"
        ),
        max_batch_size=DEFAULT_AUDIT_ARCHIVER_MAX_BATCH_SIZE,
        max_batch_wait_ms=DEFAULT_AUDIT_ARCHIVER_WAIT_MS,
        max_batch_bytes=DEFAULT_AUDIT_ARCHIVER_MAX_BATCH_BYTES,
    )


def build_platform_audit_archiver_handler(ctx: RuntimeContext) -> BatchMessageHandler:
    """Assemble ``StreamAuditArchiverHandler`` backfilling both raw_event_audit & delivery_ledger."""
    handler = StreamAuditArchiverHandler(
        object_storage=ctx.object_storage,
        backfill_targets=(ctx.raw_event_repo, ctx.delivery_ledger_repo),
        clock=ctx.clock,
    )
    return handler.handle_batch


__all__ = [
    "DEFAULT_AUDIT_ARCHIVER_MAX_BATCH_BYTES",
    "DEFAULT_AUDIT_ARCHIVER_MAX_BATCH_SIZE",
    "DEFAULT_AUDIT_ARCHIVER_WAIT_MS",
    "PLATFORM_AUDIT_ARCHIVER_CONSUMER_GROUP",
    "PLATFORM_AUDIT_ARCHIVER_TRIGGER_NAME",
    "build_platform_audit_archiver_handler",
    "build_platform_audit_archiver_trigger",
]

"""Industry-agnostic Hub-and-Spoke 2-way CRUD entity synchronization platform package.

Root package eagerly exports ONLY workflow-sandbox-pure enums & contract DTOs; host-only
processors, HTTP adapters, stream handlers, and Temporal activities/workflows are lazily resolved
via PEP 562 ``__getattr__`` so Temporal workflow sandboxes stay 100% deterministic.
"""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING

from entity_sync._enums import (
    ACTIVITY_ENTITY_INITIAL_PUSH_PAGE,
    ACTIVITY_EXECUTE_CONNECTION_ENTITY_SYNC,
    ENTITY_INITIAL_PUSH_WORKFLOW_SEGMENT,
    ENTITY_SYNC_INBOUND_CONSUMER_GROUP,
    ENTITY_SYNC_INBOUND_TOPIC,
    ENTITY_SYNC_INBOUND_TRIGGER_NAME,
    ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP,
    ENTITY_SYNC_OUTBOUND_TOPIC,
    ENTITY_SYNC_OUTBOUND_TRIGGER_NAME,
    ENTITY_SYNC_PASSTHROUGH_MODULES,
    ENTITY_SYNC_STREAM_TASK_QUEUE,
    ENTITY_SYNC_WORKFLOW_ID_PREFIX,
    HUB_SOURCE_CONNECTION_ID,
    INITIAL_PUSH_DEFAULT_BATCH_SIZE,
    INITIAL_PUSH_MAX_PAGES_PER_RUN,
    OUTBOUND_FANOUT_MAX_CONCURRENCY,
    PENDING_EXTERNAL_ID_PREFIX,
    PREVIEW_GROUP_ID,
    WORKFLOW_CONNECTION_ENTITY_SYNC,
    WORKFLOW_ENTITY_INITIAL_PUSH,
    EntitySyncAuditAction,
    EntitySyncErrorCode,
    EntitySyncIdPrefix,
    InboundSuppressionReason,
    build_entity_initial_push_workflow_id,
    entity_initial_push_workflow_id_prefix,
)
from entity_sync.connection_sync.contracts import (
    DEFAULT_MAX_SYNC_CHUNKS_PER_GENERATION,
    ConnectionEntitySyncInput,
    ConnectionEntitySyncOutcomeDto,
)
from entity_sync.contracts import (
    EntityAppRowDto,
    EntityCrudInboundCommand,
    EntityInitialPushInput,
    EntityInitialPushPageResult,
    EntityInitialPushResult,
    EntitySyncOutboundIntent,
    InboundSyncOutcome,
    OutboundDispatchOutcome,
    ParentEntityRef,
    SyncableEntityRecord,
)

if TYPE_CHECKING:
    from entity_sync.catalog import (
        ENTITY_SYNC_TRIGGER_KINDS,
        build_entity_sync_workflow_entry,
    )
    from entity_sync.connection_sync.activities import (
        MAX_SYNC_PAGES_PER_RUN,
        ConnectionEntitySyncActivities,
    )
    from entity_sync.connection_sync.workflow import ConnectionEntitySyncWorkflow
    from entity_sync.inbound_processor import EntityInboundSyncProcessor
    from entity_sync.initial_push_activities import EntityInitialPushActivities
    from entity_sync.initial_push_workflow import EntityInitialPushWorkflow
    from entity_sync.match_merge import (
        EntityMatchMergeService,
        GroupMergeReceipt,
        UnmatchedReconciliationSummary,
    )
    from entity_sync.outbound_http import HttpEntityOutboundAdapter
    from entity_sync.outbound_processor import AuthHeadersResolver, EntityOutboundSyncProcessor
    from entity_sync.ports import (
        EntityOutboundAdapterPort,
        EntitySyncEventPublisherPort,
        OutboundAdapterReceipt,
        PiiMaskers,
        SyncableEntityAdapterPort,
        SyncableEntityRegistry,
        build_syncable_entity_registry,
    )
    from entity_sync.repository_adapter import (
        RepositorySyncAdapter,
        SyncableEntityRepoPort,
        default_serialize_app_row,
    )
    from entity_sync.stream_handlers import (
        EntitySyncInboundStreamHandler,
        EntitySyncOutboundStreamHandler,
        KafkaEntitySyncIntentPublisher,
    )

_LAZY_EXPORTS: dict[str, str] = {
    "AuthHeadersResolver": "entity_sync.outbound_processor",
    "ConnectionEntitySyncActivities": "entity_sync.connection_sync.activities",
    "ConnectionEntitySyncWorkflow": "entity_sync.connection_sync.workflow",
    "ENTITY_SYNC_TRIGGER_KINDS": "entity_sync.catalog",
    "EntityInboundSyncProcessor": "entity_sync.inbound_processor",
    "EntityInitialPushActivities": "entity_sync.initial_push_activities",
    "EntityInitialPushWorkflow": "entity_sync.initial_push_workflow",
    "EntityMatchMergeService": "entity_sync.match_merge",
    "EntityOutboundAdapterPort": "entity_sync.ports",
    "EntityOutboundSyncProcessor": "entity_sync.outbound_processor",
    "EntitySyncEventPublisherPort": "entity_sync.ports",
    "EntitySyncInboundStreamHandler": "entity_sync.stream_handlers",
    "EntitySyncOutboundStreamHandler": "entity_sync.stream_handlers",
    "GroupMergeReceipt": "entity_sync.match_merge",
    "HttpEntityOutboundAdapter": "entity_sync.outbound_http",
    "KafkaEntitySyncIntentPublisher": "entity_sync.stream_handlers",
    "MAX_SYNC_PAGES_PER_RUN": "entity_sync.connection_sync.activities",
    "OutboundAdapterReceipt": "entity_sync.ports",
    "PiiMaskers": "entity_sync.ports",
    "RepositorySyncAdapter": "entity_sync.repository_adapter",
    "SyncableEntityAdapterPort": "entity_sync.ports",
    "SyncableEntityRegistry": "entity_sync.ports",
    "SyncableEntityRepoPort": "entity_sync.repository_adapter",
    "UnmatchedReconciliationSummary": "entity_sync.match_merge",
    "build_entity_sync_workflow_entry": "entity_sync.catalog",
    "build_syncable_entity_registry": "entity_sync.ports",
    "default_serialize_app_row": "entity_sync.repository_adapter",
}


def __getattr__(name: str) -> object:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module 'entity_sync' has no attribute {name!r}")
    mod = importlib.import_module(target)
    return mod.__dict__[name]


__all__ = [
    "ACTIVITY_ENTITY_INITIAL_PUSH_PAGE",
    "ACTIVITY_EXECUTE_CONNECTION_ENTITY_SYNC",
    "DEFAULT_MAX_SYNC_CHUNKS_PER_GENERATION",
    "ENTITY_INITIAL_PUSH_WORKFLOW_SEGMENT",
    "ENTITY_SYNC_INBOUND_CONSUMER_GROUP",
    "ENTITY_SYNC_INBOUND_TOPIC",
    "ENTITY_SYNC_INBOUND_TRIGGER_NAME",
    "ENTITY_SYNC_OUTBOUND_CONSUMER_GROUP",
    "ENTITY_SYNC_OUTBOUND_TOPIC",
    "ENTITY_SYNC_OUTBOUND_TRIGGER_NAME",
    "ENTITY_SYNC_PASSTHROUGH_MODULES",
    "ENTITY_SYNC_STREAM_TASK_QUEUE",
    "ENTITY_SYNC_TRIGGER_KINDS",
    "ENTITY_SYNC_WORKFLOW_ID_PREFIX",
    "HUB_SOURCE_CONNECTION_ID",
    "INITIAL_PUSH_DEFAULT_BATCH_SIZE",
    "INITIAL_PUSH_MAX_PAGES_PER_RUN",
    "MAX_SYNC_PAGES_PER_RUN",
    "OUTBOUND_FANOUT_MAX_CONCURRENCY",
    "PENDING_EXTERNAL_ID_PREFIX",
    "PREVIEW_GROUP_ID",
    "WORKFLOW_CONNECTION_ENTITY_SYNC",
    "WORKFLOW_ENTITY_INITIAL_PUSH",
    "AuthHeadersResolver",
    "ConnectionEntitySyncActivities",
    "ConnectionEntitySyncInput",
    "ConnectionEntitySyncOutcomeDto",
    "ConnectionEntitySyncWorkflow",
    "EntityAppRowDto",
    "EntityCrudInboundCommand",
    "EntityInboundSyncProcessor",
    "EntityInitialPushActivities",
    "EntityInitialPushInput",
    "EntityInitialPushPageResult",
    "EntityInitialPushResult",
    "EntityInitialPushWorkflow",
    "EntityMatchMergeService",
    "EntityOutboundAdapterPort",
    "EntityOutboundSyncProcessor",
    "EntitySyncAuditAction",
    "EntitySyncErrorCode",
    "EntitySyncEventPublisherPort",
    "EntitySyncIdPrefix",
    "EntitySyncInboundStreamHandler",
    "EntitySyncOutboundIntent",
    "EntitySyncOutboundStreamHandler",
    "GroupMergeReceipt",
    "HttpEntityOutboundAdapter",
    "InboundSuppressionReason",
    "InboundSyncOutcome",
    "KafkaEntitySyncIntentPublisher",
    "OutboundAdapterReceipt",
    "OutboundDispatchOutcome",
    "ParentEntityRef",
    "PiiMaskers",
    "RepositorySyncAdapter",
    "SyncableEntityAdapterPort",
    "SyncableEntityRecord",
    "SyncableEntityRegistry",
    "SyncableEntityRepoPort",
    "UnmatchedReconciliationSummary",
    "build_entity_initial_push_workflow_id",
    "build_entity_sync_workflow_entry",
    "build_syncable_entity_registry",
    "default_serialize_app_row",
    "entity_initial_push_workflow_id_prefix",
]

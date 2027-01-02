"""Composition-root unit tests verifying all Layer-1 platform ORM tables and MT RLS parity."""

from __future__ import annotations

import pytest

from audit import AuditLogRecord, RawEventAuditRecord
from calendars.models import OperationalCalendarEventRecord
from connections import (
    ConnectionEntityRecord,
    ConnectionOAuthTokenRecord,
    ConnectionRecord,
    SyncRunRecord,
)
from correlation.links_models import WorkflowLinkRecord
from correlation.models import WorkflowCorrelationRecord
from database import Base
from delivery_ledger import DeliveryLedgerRecord
from entity_map import EntitySyncRouteRecord, GlobalEntityMapRecord
from notification.models import (
    NotificationCooldownBucketRecord,
    NotificationDeliveryRecord,
    NotificationInboxStateRecord,
    NotificationRecordOrm,
    NotificationRouteRecord,
    NotificationTemplateRecord,
    NotificationUserPreferenceRecord,
)
from policies import PolicyRecord
from replay.models import ReplayLedgerRecord
from sharding.migrations.tenant_overlay_specs import PLATFORM_OVERLAY_SPECS, PLATFORM_TENANT_TABLES
from strace.models import TraceEventRecord, TraceRecordLinkRecord
from temporal.index.models import (
    WorkflowExecutionIndexRecord,
    WorkflowIndexCheckpointRecord,
    WorkflowScheduleIndexRecord,
)
from webhooks import WebhookEndpointRecord, WebhookEventRouteRecord

EXPECTED_LAYER1_TABLES: frozenset[str] = frozenset(
    {
        "delivery_ledger",
        "audit_log",
        "raw_event_audit",
        "global_entity_map",
        "entity_sync_routes",
        "connections",
        "connection_entities",
        "sync_runs",
        "connection_oauth_tokens",
        "trace_events",
        "trace_record_links",
        "workflow_executions_index",
        "workflow_schedules_index",
        "workflow_index_checkpoints",
        "replay_ledger",
        "webhook_endpoints",
        "webhook_event_routes",
        "policies",
        "operational_calendar_events",
        "notification_routes",
        "notification_templates",
        "notification_cooldown_buckets",
        "notification_records",
        "notification_deliveries",
        "notification_inbox_states",
        "notification_user_preferences",
        "platform_workflow_correlations",
        "platform_workflow_links",
    }
)


@pytest.mark.unit
def test_platform_base_metadata_composes_all_layer1_tables() -> None:
    registered_tablenames = {
        DeliveryLedgerRecord.__tablename__,
        AuditLogRecord.__tablename__,
        RawEventAuditRecord.__tablename__,
        GlobalEntityMapRecord.__tablename__,
        EntitySyncRouteRecord.__tablename__,
        ConnectionRecord.__tablename__,
        ConnectionEntityRecord.__tablename__,
        SyncRunRecord.__tablename__,
        ConnectionOAuthTokenRecord.__tablename__,
        TraceEventRecord.__tablename__,
        TraceRecordLinkRecord.__tablename__,
        WorkflowExecutionIndexRecord.__tablename__,
        WorkflowScheduleIndexRecord.__tablename__,
        WorkflowIndexCheckpointRecord.__tablename__,
        ReplayLedgerRecord.__tablename__,
        WebhookEndpointRecord.__tablename__,
        WebhookEventRouteRecord.__tablename__,
        PolicyRecord.__tablename__,
        OperationalCalendarEventRecord.__tablename__,
        NotificationRouteRecord.__tablename__,
        NotificationTemplateRecord.__tablename__,
        NotificationCooldownBucketRecord.__tablename__,
        NotificationRecordOrm.__tablename__,
        NotificationDeliveryRecord.__tablename__,
        NotificationInboxStateRecord.__tablename__,
        NotificationUserPreferenceRecord.__tablename__,
        WorkflowCorrelationRecord.__tablename__,
        WorkflowLinkRecord.__tablename__,
    }
    assert registered_tablenames == EXPECTED_LAYER1_TABLES
    assert EXPECTED_LAYER1_TABLES.issubset(set(Base.metadata.tables.keys()))


@pytest.mark.unit
def test_multi_tenant_rls_overlay_covers_every_layer1_platform_table() -> None:
    """CI drift guard: every Layer-1 platform data-plane table MUST have MT RLS coverage."""
    overlay_tables = frozenset(PLATFORM_TENANT_TABLES)
    assert overlay_tables == EXPECTED_LAYER1_TABLES, (
        f"MT RLS overlay drift detected. Missing: {EXPECTED_LAYER1_TABLES - overlay_tables}, "
        f"Extra: {overlay_tables - EXPECTED_LAYER1_TABLES}"
    )
    spec_tables = frozenset(spec.table_name for spec in PLATFORM_OVERLAY_SPECS)
    assert spec_tables == EXPECTED_LAYER1_TABLES

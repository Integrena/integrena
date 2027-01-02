import type {
  WorkflowActionResult,
  WorkflowCatalogItem,
  WorkflowExecutionDetail,
  WorkflowExecutionPage,
  WorkflowRunLinkTree,
  WorkflowSchedulePage,
} from '../../../domain';
import type {
  ScheduleListWireSchema,
  WorkflowActionWireSchema,
  WorkflowCatalogListWireSchema,
  WorkflowDetailWireSchema,
  WorkflowRunLinksWireSchema,
  WorkflowSummaryWireSchema,
} from '../schemas';
import {
  mapLineageDelivery,
  mapLineageTrace,
  mapRawEventLineage,
  mapWorkflowLinkNode,
} from './mappers';

export function mapWorkflowSummary(
  item: ReturnType<typeof WorkflowSummaryWireSchema.parse>,
): WorkflowExecutionPage['items'][number] {
  return {
    workflowId: item.workflow_id,
    runId: item.run_id,
    workflowType: item.workflow_type,
    displayName: item.display_name,
    tags: item.tags,
    triggerLabel: item.trigger_label,
    targetSummary: item.target_summary ?? null,
    status: item.status,
    taskQueue: item.task_queue,
    startTimeUtc: item.start_time_utc,
    closeTimeUtc: item.close_time_utc,
    executionDurationMs: item.execution_duration_ms,
    historyLength: item.history_length,
    recordsSummary: item.records_summary ?? null,
  };
}

export function mapWorkflowAction(
  w: ReturnType<typeof WorkflowActionWireSchema.parse>,
): WorkflowActionResult {
  return {
    status: w.status,
    resourceId: w.resource_id,
    auditLogId: w.audit_log_id,
  };
}

export function mapWorkflowCatalogItems(
  w: ReturnType<typeof WorkflowCatalogListWireSchema.parse>,
): readonly WorkflowCatalogItem[] {
  return w.items.map((item) => ({
    workflowType: item.workflow_type,
    displayName: item.display_name,
    tags: item.tags,
    triggerKinds: item.trigger_kinds,
    taskQueue: item.task_queue,
    description: item.description,
    entityKeys: item.entity_keys,
    entityFilters: item.entity_filters,
    bulkView: item.bulk_view ?? null,
    isSystem: item.is_system,
    connectionId: item.connection_id ?? null,
    connectionEntityId: item.connection_entity_id ?? null,
    workflowIdPrefix: item.workflow_id_prefix ?? null,
    scheduleId: item.schedule_id ?? null,
    activeScheduleCount: item.active_schedule_count,
    nextScheduledRunUtc: item.next_scheduled_run_utc ?? null,
    latestRunId: item.latest_run_id ?? null,
    latestRunStatus: item.latest_run_status ?? null,
    latestRunStartedAtUtc: item.latest_run_started_at_utc ?? null,
    flowGroupKey: item.flow_group_key ?? null,
    flowGroupLabel: item.flow_group_label ?? null,
    parentWorkflowType: item.parent_workflow_type ?? null,
    stepOrder: item.step_order,
    waitingLinksCount: item.waiting_links_count,
  }));
}

export function mapWorkflowDetail(
  w: ReturnType<typeof WorkflowDetailWireSchema.parse>,
): WorkflowExecutionDetail {
  return {
    summary: mapWorkflowSummary(w.summary),
    steps: w.steps.map((s) => ({
      eventId: s.event_id,
      stepKind: s.step_kind,
      name: s.name,
      status: s.status,
      attempt: s.attempt,
      timestampUtc: s.timestamp_utc,
      durationMs: s.duration_ms,
      errorMessage: s.error_message,
    })),
    historyTruncated: w.history_truncated,
    totalHistoryLength: w.total_history_length,
    traceId: w.trace_id ?? null,
    correlationId: w.correlation_id ?? null,
    rawEvent: w.raw_event ? mapRawEventLineage(w.raw_event) : null,
    quarantinedEvents: (w.quarantined_events ?? []).map((q) => mapRawEventLineage(q)),
    deliveries: (w.deliveries ?? []).map((d) => mapLineageDelivery(d)),
    batchRecords: (w.batch_records ?? []).map((rec) => ({
      entityKey: rec.entity_key,
      recordId: rec.record_id,
      displayKey: rec.display_key,
      secondaryKey: rec.secondary_key ?? null,
      summary: rec.summary ?? null,
      status: rec.status ?? null,
      deliveryStatus: rec.delivery_status ?? null,
    })),
    batchRecordsTotal: w.batch_records_total ?? (w.batch_records?.length ?? 0),
    recordsTabMode: w.records_tab_mode,
    traces: (w.traces ?? []).map((t) => mapLineageTrace(t)),
    pipelineSummary: w.pipeline_summary
      ? {
          stagesShape: w.pipeline_summary.stages_shape,
          headline: w.pipeline_summary.headline,
          recordsFetched: w.pipeline_summary.records_fetched,
          recordsProcessed: w.pipeline_summary.records_processed,
          recordsQuarantined: w.pipeline_summary.records_quarantined,
          recordsDelivered: w.pipeline_summary.records_delivered,
          stages: w.pipeline_summary.stages.map((st) => ({
            stageId: st.stage_id,
            label: st.label,
            outcome: st.outcome,
            headline: st.headline,
            detail: st.detail ?? null,
            recordCount: st.record_count,
          })),
        }
      : null,
  };
}

export function mapWorkflowRunLinkTree(
  w: ReturnType<typeof WorkflowRunLinksWireSchema.parse>,
): WorkflowRunLinkTree {
  return {
    workflowId: w.workflow_id,
    parentLink: w.parent_link ? mapWorkflowLinkNode(w.parent_link) : null,
    counts: {
      waiting: w.counts.waiting,
      running: w.counts.running,
      completed: w.counts.completed,
      failed: w.counts.failed,
      expired: w.counts.expired,
      cancelled: w.counts.cancelled,
      lateSuppressed: w.counts.late_suppressed,
      total: w.counts.total,
    },
    items: w.items.map((item) => mapWorkflowLinkNode(item)),
    nextCursor: w.next_cursor ?? null,
  };
}

export function mapWorkflowSchedulePage(
  w: ReturnType<typeof ScheduleListWireSchema.parse>,
): WorkflowSchedulePage {
  return {
    items: w.items.map((item) => ({
      scheduleId: item.schedule_id,
      workflowType: item.workflow_type,
      displayName: item.display_name,
      tags: item.tags,
      targetSummary: item.target_summary ?? null,
      paused: item.paused,
      notes: item.notes,
      cadenceLabel: item.cadence_label,
      nextActionUtc: item.next_action_utc,
      recentActionCount: item.recent_action_count,
    })),
    nextPageToken: w.next_page_token,
  };
}

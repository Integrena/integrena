import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  WorkflowActionResult,
  WorkflowCatalogItem,
  WorkflowExecutionDetail,
  WorkflowExecutionPage,
  WorkflowSchedulePage,
} from '../../../domain';
import type { ListSchedulesParams, ListWorkflowsParams } from '../../../ports';
import { parseAndMapResult } from '../parse-wire';
import {
  ScheduleListWireSchema,
  WorkflowActionWireSchema,
  WorkflowCatalogListWireSchema,
  WorkflowDetailWireSchema,
  WorkflowListWireSchema,
  type WorkflowSummaryWireSchema,
} from '../schemas';
import {
  encodePathSegments,
  mapLineageDelivery,
  mapLineageTrace,
  mapRawEventLineage,
} from './mappers';

function mapWorkflowSummary(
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

function mapWorkflowAction(
  w: ReturnType<typeof WorkflowActionWireSchema.parse>,
): WorkflowActionResult {
  return {
    status: w.status,
    resourceId: w.resource_id,
    auditLogId: w.audit_log_id,
  };
}

export class WorkflowsHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
  }

  public async listWorkflowCatalog(
    signal?: AbortSignal,
  ): Promise<Result<readonly WorkflowCatalogItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/workflows/catalog', { signal });
    return parseAndMapResult(
      raw,
      WorkflowCatalogListWireSchema,
      (w) =>
        w.items.map((item) => ({
          workflowType: item.workflow_type,
          displayName: item.display_name,
          tags: item.tags,
          triggerKind: item.trigger_kind,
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
        })),
      'GET /api/v1/workflows/catalog',
      this.logger,
    );
  }

  public async listWorkflows(
    params?: ListWorkflowsParams,
    signal?: AbortSignal,
  ): Promise<Result<WorkflowExecutionPage, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/workflows', {
      signal,
      params: {
        status: params?.status,
        tag: params?.tag,
        workflow_type: params?.workflowType,
        task_queue: params?.taskQueue,
        workflow_id_prefix: params?.workflowIdPrefix,
        page_size: params?.pageSize,
        next_page_token: params?.nextPageToken,
      },
    });
    return parseAndMapResult(
      raw,
      WorkflowListWireSchema,
      (w) => ({
        items: w.items.map((item) => mapWorkflowSummary(item)),
        nextPageToken: w.next_page_token,
      }),
      'GET /api/v1/workflows',
      this.logger,
    );
  }

  public async getWorkflowDetail(
    workflowId: string,
    runId?: string,
    signal?: AbortSignal,
  ): Promise<Result<WorkflowExecutionDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/workflows/${encodePathSegments(workflowId)}`,
      { signal, params: { run_id: runId } },
    );
    return parseAndMapResult(
      raw,
      WorkflowDetailWireSchema,
      (w) => ({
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
      }),
      'GET /api/v1/workflows/{workflow_id}',
      this.logger,
    );
  }

  public async cancelWorkflow(
    workflowId: string,
    reason: string,
    runId?: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/workflows/${encodePathSegments(workflowId)}/cancel`,
      { reason, run_id: runId ?? null },
    );
    return parseAndMapResult(
      raw,
      WorkflowActionWireSchema,
      mapWorkflowAction,
      'POST /api/v1/workflows/{workflow_id}/cancel',
      this.logger,
    );
  }

  public async terminateWorkflow(
    workflowId: string,
    reason: string,
    runId?: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/workflows/${encodePathSegments(workflowId)}/terminate`,
      { reason, run_id: runId ?? null },
    );
    return parseAndMapResult(
      raw,
      WorkflowActionWireSchema,
      mapWorkflowAction,
      'POST /api/v1/workflows/{workflow_id}/terminate',
      this.logger,
    );
  }

  public async listWorkflowSchedules(
    params?: ListSchedulesParams,
    signal?: AbortSignal,
  ): Promise<Result<WorkflowSchedulePage, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/workflows/schedules', {
      signal,
      params: {
        workflow_type: params?.workflowType,
        schedule_id: params?.scheduleId,
        page_size: params?.pageSize,
        next_page_token: params?.nextPageToken,
      },
    });
    return parseAndMapResult(
      raw,
      ScheduleListWireSchema,
      (w) => ({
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
      }),
      'GET /api/v1/workflows/schedules',
      this.logger,
    );
  }

  public async pauseSchedule(
    scheduleId: string,
    reason: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/workflows/schedules/${encodePathSegments(scheduleId)}/pause`,
      { reason },
    );
    return parseAndMapResult(
      raw,
      WorkflowActionWireSchema,
      mapWorkflowAction,
      'POST /api/v1/workflows/schedules/{schedule_id}/pause',
      this.logger,
    );
  }

  public async unpauseSchedule(
    scheduleId: string,
    reason: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/workflows/schedules/${encodePathSegments(scheduleId)}/unpause`,
      { reason },
    );
    return parseAndMapResult(
      raw,
      WorkflowActionWireSchema,
      mapWorkflowAction,
      'POST /api/v1/workflows/schedules/{schedule_id}/unpause',
      this.logger,
    );
  }

  public async triggerSchedule(
    scheduleId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const raw = await this.http.post<unknown>(
      `/api/v1/workflows/schedules/${encodePathSegments(scheduleId)}/trigger`,
      {},
    );
    return parseAndMapResult(
      raw,
      WorkflowActionWireSchema,
      mapWorkflowAction,
      'POST /api/v1/workflows/schedules/{schedule_id}/trigger',
      this.logger,
    );
  }
}

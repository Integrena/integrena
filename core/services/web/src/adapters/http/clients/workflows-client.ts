import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  WorkflowActionResult,
  WorkflowCatalogItem,
  WorkflowExecutionDetail,
  WorkflowExecutionPage,
  WorkflowRunLinkTree,
  WorkflowSchedulePage,
} from '../../../domain';
import type {
  GetWorkflowLinksParams,
  ListSchedulesParams,
  ListWorkflowsParams,
} from '../../../ports';
import { parseAndMapResult } from '../parse-wire';
import {
  ScheduleListWireSchema,
  WorkflowActionWireSchema,
  WorkflowCatalogListWireSchema,
  WorkflowDetailWireSchema,
  WorkflowListWireSchema,
  WorkflowRunLinksWireSchema,
} from '../schemas';
import { encodePathSegments } from './mappers';
import {
  mapWorkflowAction,
  mapWorkflowCatalogItems,
  mapWorkflowDetail,
  mapWorkflowRunLinkTree,
  mapWorkflowSchedulePage,
  mapWorkflowSummary,
} from './workflow-mappers';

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
      mapWorkflowCatalogItems,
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
      mapWorkflowDetail,
      'GET /api/v1/workflows/{workflow_id}',
      this.logger,
    );
  }

  public async getWorkflowLinks(
    params: GetWorkflowLinksParams,
    signal?: AbortSignal,
  ): Promise<Result<WorkflowRunLinkTree, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/workflows/${encodePathSegments(params.workflowId)}/links`,
      {
        signal,
        params: {
          status: params.status,
          limit: params.limit,
          cursor: params.cursor ?? undefined,
        },
      },
    );
    return parseAndMapResult(
      raw,
      WorkflowRunLinksWireSchema,
      mapWorkflowRunLinkTree,
      'GET /api/v1/workflows/{workflow_id}/links',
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
      mapWorkflowSchedulePage,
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

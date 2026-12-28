import { type ApiProblem, err, ok, type Result } from '@integrena/ui/network';
import type {
  WorkflowActionResult,
  WorkflowCatalogItem,
  WorkflowExecutionDetail,
  WorkflowExecutionPage,
  WorkflowExecutionSummary,
  WorkflowSchedulePage,
  WorkflowScheduleSummary,
} from '../../domain';
import type { ListSchedulesParams, ListWorkflowsParams } from '../../ports';
import { SEED_DELIVERIES } from '../seed-fixtures';
import type { InMemoryRepoContext } from './context';
import {
  SEED_WORKFLOW_CATALOG,
  SEED_WORKFLOW_EXECUTIONS,
  SEED_WORKFLOW_SCHEDULES,
} from './workflows-fixtures';

export class InMemoryWorkflowsStore {
  private readonly ctx: InMemoryRepoContext;

  private workflowsData: WorkflowExecutionSummary[] = [...SEED_WORKFLOW_EXECUTIONS];
  private schedulesData: WorkflowScheduleSummary[] = [...SEED_WORKFLOW_SCHEDULES];

  constructor(ctx: InMemoryRepoContext) {
    this.ctx = ctx;
  }

  public async listWorkflowCatalog(): Promise<Result<readonly WorkflowCatalogItem[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly WorkflowCatalogItem[]>();
    if (forced) return forced;
    return ok(SEED_WORKFLOW_CATALOG);
  }

  public async listWorkflows(
    params?: ListWorkflowsParams,
  ): Promise<Result<WorkflowExecutionPage, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowExecutionPage>();
    if (forced) return forced;
    let items = [...this.workflowsData];
    if (params?.status) items = items.filter((w) => w.status === params.status);
    if (params?.tag) {
      const normalized = params.tag.trim().toLowerCase();
      items = items.filter((w) => w.tags.some((t) => t.trim().toLowerCase() === normalized));
    }
    if (params?.taskQueue) items = items.filter((w) => w.taskQueue === params.taskQueue);
    if (params?.workflowType) items = items.filter((w) => w.workflowType === params.workflowType);
    if (params?.workflowIdPrefix) {
      const prefix = params.workflowIdPrefix;
      items = items.filter((w) => w.workflowId.startsWith(prefix));
    }
    return ok({ items, nextPageToken: null });
  }

  public async getWorkflowDetail(
    workflowId: string,
  ): Promise<Result<WorkflowExecutionDetail, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowExecutionDetail>();
    if (forced) return forced;
    const found = this.workflowsData.find((w) => w.workflowId === workflowId);
    if (!found) {
      return err({ code: 'NOT_FOUND', status: 404, message: `Workflow '${workflowId}' not found` });
    }
    return ok({
      summary: found,
      steps: [
        {
          eventId: 1,
          stepKind: 'WORKFLOW',
          name: found.workflowType,
          status: 'STARTED',
          attempt: 1,
          timestampUtc: found.startTimeUtc,
          durationMs: null,
          errorMessage: null,
        },
        {
          eventId: 5,
          stepKind: 'ACTIVITY',
          name: 'energy.execute_connection_entity_sync',
          status: 'COMPLETED',
          attempt: 1,
          timestampUtc: found.closeTimeUtc ?? found.startTimeUtc,
          durationMs: 320,
          errorMessage: null,
        },
      ],
      historyTruncated: false,
      totalHistoryLength: found.historyLength,
      traceId: 'ig_trc_wf_001',
      correlationId: found.workflowId,
      rawEvent: {
        id: 'ig_raw_wf_001',
        sourceSystem: 'landis_gyr',
        eventType: 'stream:energy.outages.realtime',
        status: 'NORMALIZED',
        payloadSha256: 'a'.repeat(64),
        payloadBytes: 512,
        bronzeUri: null,
        traceId: 'ig_trc_wf_001',
        correlationId: found.workflowId,
        httpStatusCode: 200,
        requestPayloadJson: {
          batchId: found.workflowId,
          receivedCount: 2,
          events: [
            { externalEventId: 'HES-OUT-001', meterSerial: 'MTR-LG-100001', severity: 'FEEDER' },
          ],
        },
        responsePayloadJson: { processedCount: 2, rejectedCount: 0, status: 'NORMALIZED' },
        receivedAtUtc: found.startTimeUtc ?? '2026-12-11T06:30:00Z',
        processedAtUtc: found.closeTimeUtc ?? found.startTimeUtc ?? '2026-12-11T06:30:01Z',
      },
      deliveries: SEED_DELIVERIES.slice(0, 1).map((d) => ({
        id: d.id,
        targetSystem: d.targetSystem,
        transport: d.transport,
        status: d.status,
        externalAckId: d.externalAckId,
        httpStatusCode: d.httpStatusCode,
        errorCode: d.errorCode,
        idempotencyKey: d.idempotencyKey,
        entityType: d.entityType,
        entityId: d.entityId,
        containsPii: d.containsPii,
        correlationId: d.correlationId,
        attemptCount: d.attemptCount,
        recordCount: d.recordCount,
        payloadSha256: d.payloadSha256,
        errorDetail: d.errorDetail,
        outboundPayloadUri: d.outboundPayloadUri,
        requestPayloadJson: { clusterRefId: d.entityId, count: d.recordCount },
        responsePayloadJson: d.externalAckId
          ? { ackId: d.externalAckId, accepted: d.recordCount }
          : null,
        createdAtUtc: d.createdAtUtc,
        deliveredAtUtc: d.deliveredAtUtc,
      })),
      batchRecords: [
        {
          entityKey: 'meter_events',
          recordId: 'ig_mev_001',
          displayKey: 'HES-OUT-001',
          secondaryKey: 'MTR-LG-100001',
          summary: 'OUTAGE · FEEDER · FDR-NORTH-12',
          status: 'OPEN',
          deliveryStatus: 'DELIVERED',
        },
      ],
      batchRecordsTotal: 1,
      traces: [
        {
          traceId: 'ig_trc_wf_001',
          parentTraceId: null,
          originalTraceId: 'ig_trc_wf_001',
          correlationId: found.workflowId,
          status: found.status,
          primaryLayer: 'trace',
          replayCount: 0,
          createdAt: found.startTimeUtc ?? '2026-12-11T06:30:00Z',
        },
      ],
    });
  }

  public async cancelWorkflow(
    workflowId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.workflowsData = this.workflowsData.map((w) =>
      w.workflowId === workflowId ? { ...w, status: 'CANCELED' } : w,
    );
    return ok({ status: 'CANCELED', resourceId: workflowId, auditLogId: 'ig_aud_cancel' });
  }

  public async terminateWorkflow(
    workflowId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.workflowsData = this.workflowsData.map((w) =>
      w.workflowId === workflowId ? { ...w, status: 'TERMINATED' } : w,
    );
    return ok({ status: 'TERMINATED', resourceId: workflowId, auditLogId: 'ig_aud_term' });
  }

  public async listWorkflowSchedules(
    params?: ListSchedulesParams,
  ): Promise<Result<WorkflowSchedulePage, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowSchedulePage>();
    if (forced) return forced;
    let items = [...this.schedulesData];
    if (params?.workflowType) {
      items = items.filter((s) => s.workflowType === params.workflowType);
    }
    if (params?.scheduleId) {
      items = items.filter((s) => s.scheduleId === params.scheduleId);
    }
    return ok({ items, nextPageToken: null });
  }

  public async pauseSchedule(
    scheduleId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.schedulesData = this.schedulesData.map((s) =>
      s.scheduleId === scheduleId ? { ...s, paused: true } : s,
    );
    return ok({ status: 'PAUSED', resourceId: scheduleId, auditLogId: 'ig_aud_pause' });
  }

  public async unpauseSchedule(
    scheduleId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    this.schedulesData = this.schedulesData.map((s) =>
      s.scheduleId === scheduleId ? { ...s, paused: false } : s,
    );
    return ok({ status: 'ACTIVE', resourceId: scheduleId, auditLogId: 'ig_aud_unpause' });
  }

  public async triggerSchedule(
    scheduleId: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<WorkflowActionResult>();
    if (forced) return forced;
    return ok({ status: 'TRIGGERED', resourceId: scheduleId, auditLogId: 'ig_aud_trigger' });
  }
}

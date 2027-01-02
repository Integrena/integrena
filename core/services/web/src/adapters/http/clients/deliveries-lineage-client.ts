import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  AuditLogItem,
  DeliveryReplayResult,
  LineageSearchResult,
  OpsPage,
  ReplayExecuteCommand,
  ReplayExecuteResult,
  ReplayPreviewRequest,
  ReplayPreviewResult,
} from '../../../domain';
import type { ListAuditLogParams } from '../../../ports';
import { parseAndMapResult } from '../parse-wire';
import {
  AuditLogListWireSchema,
  DeliveryReplayWireSchema,
  LineageSearchWireSchema,
  ReplayExecuteWireSchema,
  ReplayPreviewWireSchema,
} from '../schemas';
import {
  mapLineageDelivery,
  mapLineageTrace,
  mapRawEventLineage,
  mapWorkflowLinkNode,
} from './mappers';

export class DeliveriesLineageHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
  }

  public async replayDelivery(
    deliveryId: string,
    reason: string,
    idempotencyKey?: string,
  ): Promise<Result<DeliveryReplayResult, ApiProblem>> {
    const cleanKey = idempotencyKey?.trim() || undefined;
    const raw = await this.http.post<unknown>(
      `/api/v1/deliveries/${encodeURIComponent(deliveryId)}/replay`,
      { reason, idempotency_key: cleanKey },
      { idempotencyKey: cleanKey },
    );
    return parseAndMapResult(
      raw,
      DeliveryReplayWireSchema,
      (w) => ({
        deliveryId: w.delivery_id,
        replayId: w.replay_id,
        newTraceId: w.new_trace_id,
        auditLogId: w.audit_log_id,
        wasIdempotencyHit: w.was_idempotency_hit,
      }),
      'POST /api/v1/deliveries/{delivery_id}/replay',
      this.logger,
      202,
    );
  }

  public async searchLineage(
    query: string,
    signal?: AbortSignal,
  ): Promise<Result<LineageSearchResult, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/lineage/search', {
      signal,
      params: { q: query },
    });
    return parseAndMapResult(
      raw,
      LineageSearchWireSchema,
      (w) => ({
        query: w.query,
        piiMasked: w.pii_masked,
        diagnosis: {
          severity: w.diagnosis.severity,
          hasFailures: w.diagnosis.has_failures,
          headline: w.diagnosis.headline,
          remediationHint: w.diagnosis.remediation_hint ?? '',
        },
        matchedRecords: w.matched_records.map((rec) => ({
          entityKey: rec.entity_key,
          label: rec.label,
          recordId: rec.record_id,
          displayKey: rec.display_key,
          piiProtected: rec.pii_protected,
          data: rec.data,
        })),
        relatedRecords: w.related_records.map((rel) => ({
          entityKey: rel.entity_key,
          label: rel.label,
          relationshipLabel: rel.relationship_label,
          direction: rel.direction,
          recordId: rel.record_id,
          displayKey: rel.display_key,
          data: rel.data,
        })),
        rawEvents: w.raw_events.map((ev) => mapRawEventLineage(ev)),
        traces: w.traces.map((t) => mapLineageTrace(t)),
        deliveries: w.deliveries.map((d) => mapLineageDelivery(d)),
        gemEntries: w.gem_entries.map((g) => ({
          id: g.id,
          groupId: g.group_id,
          connectionId: g.connection_id,
          externalSystem: g.external_system,
          externalEntity: g.external_entity,
          externalId: g.external_id,
          entityType: g.entity_type,
          lifecycleState: g.lifecycle_state,
          lastOperation: g.last_operation,
          syncStatus: g.sync_status,
          lastTraceId: g.last_trace_id,
          lastErrorCode: g.last_error_code,
          lastErrorSummary: g.last_error_summary,
        })),
        workflowLinks: w.workflow_links.map((item) => mapWorkflowLinkNode(item)),
      }),
      'GET /api/v1/lineage/search',
      this.logger,
    );
  }

  public async listAuditLog(
    params?: ListAuditLogParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<AuditLogItem>, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/audit-log', {
      signal,
      params: {
        actor_subject: params?.actorSubject,
        action: params?.action,
        resource_type: params?.resourceType,
        resource_id: params?.resourceId,
        from_utc: params?.fromUtc,
        to_utc: params?.toUtc,
        limit: params?.limit,
        offset: params?.offset,
      },
    });
    return parseAndMapResult(
      raw,
      AuditLogListWireSchema,
      (w) => ({
        totalCount: w.total_count,
        items: w.items.map((a) => ({
          id: a.id,
          actorSubject: a.actor_subject,
          action: a.action,
          resourceType: a.resource_type,
          resourceId: a.resource_id,
          reason: a.reason,
          metadata: a.metadata,
          createdAtUtc: a.created_at_utc,
        })),
      }),
      'GET /api/v1/audit-log',
      this.logger,
    );
  }

  public async previewReplay(
    request: ReplayPreviewRequest,
  ): Promise<Result<ReplayPreviewResult, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/replay/preview', {
      target_stage: request.targetStage,
      target_type: request.targetType,
      target_id: request.targetId,
      modified_payload: request.modifiedPayload ?? null,
    });
    return parseAndMapResult(
      raw,
      ReplayPreviewWireSchema,
      (w) => ({
        targetId: w.target_id,
        targetType: w.target_type,
        targetStage: w.target_stage,
        affectedEntityCount: w.affected_entity_count,
        totalRecordCount: w.total_record_count,
        windowStartUtc: w.window_start_utc,
        windowEndUtc: w.window_end_utc,
        estimatedDurationSeconds: w.estimated_duration_seconds,
        willDeliverToEgress: w.will_deliver_to_egress,
        requiresIdempotencyKey: w.requires_idempotency_key,
      }),
      'POST /api/v1/replay/preview',
      this.logger,
    );
  }

  public async executeReplay(
    command: ReplayExecuteCommand,
  ): Promise<Result<ReplayExecuteResult, ApiProblem>> {
    const cleanKey = command.idempotencyKey?.trim() || undefined;
    const raw = await this.http.post<unknown>(
      '/api/v1/replay/execute',
      {
        target_stage: command.targetStage,
        target_type: command.targetType,
        target_id: command.targetId,
        reason: command.reason,
        idempotency_key: cleanKey,
        original_trace_id: command.originalTraceId ?? null,
        correlation_id: command.correlationId ?? null,
        payload_override: command.payloadOverride ?? null,
      },
      { idempotencyKey: cleanKey },
    );
    return parseAndMapResult(
      raw,
      ReplayExecuteWireSchema,
      (w) => ({
        replayId: w.replay_id,
        traceId: w.trace_id,
        targetStage: w.target_stage,
        targetType: w.target_type,
        targetId: w.target_id,
        status: w.status,
        initiatedAtUtc: w.initiated_at_utc,
        auditLogId: w.audit_log_id,
        wasIdempotencyHit: w.was_idempotency_hit,
      }),
      'POST /api/v1/replay/execute',
      this.logger,
      202,
    );
  }
}

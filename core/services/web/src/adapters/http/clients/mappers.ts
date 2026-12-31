import type { ApiProblem, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  DataEntityColumn,
  DataEntityRecordDetail,
  DataEntityRecordsPage,
  DataRecordRawEventLineage,
  LineageBatchSummary,
  LineageDeliverySummary,
  LineageTraceItem,
  WorkflowLinkNode,
} from '../../../domain';
import { parseAndMapResult } from '../parse-wire';
import {
  DataEntityRecordDetailWireSchema,
  DataEntityRecordsWireSchema,
  type LineageBatchSummaryWireSchema,
  type LineageTraceItemWireSchema,
  type WorkflowLinkNodeWireSchema,
} from '../schemas';

export function mapVoidResult(raw: Result<unknown, ApiProblem>): Result<void, ApiProblem> {
  if (!raw.ok) {
    return raw;
  }
  return { ok: true, value: undefined };
}

export function encodePathSegments(raw: string): string {
  return raw
    .split('/')
    .map((segment) => {
      if (segment === '.') return '%2E';
      if (segment === '..') return '%2E%2E';
      return encodeURIComponent(segment);
    })
    .join('/');
}

export function mapColumnSchema(c: {
  readonly key: string;
  readonly label: string;
  readonly data_type: string;
  readonly primary: boolean;
  readonly pii: boolean;
  readonly filterable: boolean;
  readonly sortable: boolean;
  readonly hidden_by_default: boolean;
}): DataEntityColumn {
  return {
    key: c.key,
    label: c.label,
    dataType: c.data_type,
    primary: c.primary,
    pii: c.pii,
    filterable: c.filterable,
    sortable: c.sortable,
    hiddenByDefault: c.hidden_by_default,
  };
}

export function mapRawEventLineage(r: {
  readonly id: string;
  readonly source_system: string;
  readonly event_type: string;
  readonly status: string;
  readonly quarantine_reason_code?: string | null;
  readonly payload_sha256: string;
  readonly payload_bytes: number;
  readonly bronze_uri: string | null;
  readonly payload_hot_ref?: string | null;
  readonly source_stream_ref?: string | null;
  readonly remediation_hint?: string | null;
  readonly payload_read_source?: string | null;
  readonly trace_id?: string | null;
  readonly correlation_id?: string | null;
  readonly http_status_code?: number | null;
  readonly request_payload_json?: Readonly<Record<string, unknown>> | null;
  readonly response_payload_json?: Readonly<Record<string, unknown>> | null;
  readonly received_at_utc: string;
  readonly processed_at_utc?: string | null;
}): DataRecordRawEventLineage {
  return {
    id: r.id,
    sourceSystem: r.source_system,
    eventType: r.event_type,
    status: r.status,
    quarantineReasonCode: r.quarantine_reason_code ?? null,
    payloadSha256: r.payload_sha256,
    payloadBytes: r.payload_bytes,
    bronzeUri: r.bronze_uri,
    payloadHotRef: r.payload_hot_ref ?? null,
    sourceStreamRef: r.source_stream_ref ?? null,
    remediationHint: r.remediation_hint ?? null,
    payloadReadSource: r.payload_read_source ?? null,
    traceId: r.trace_id ?? null,
    correlationId: r.correlation_id ?? null,
    httpStatusCode: r.http_status_code ?? null,
    requestPayloadJson: r.request_payload_json ?? null,
    responsePayloadJson: r.response_payload_json ?? null,
    receivedAtUtc: r.received_at_utc,
    processedAtUtc: r.processed_at_utc ?? null,
  };
}

export function mapLineageDelivery(d: {
  readonly id: string;
  readonly target_system: string;
  readonly transport: string;
  readonly status: LineageDeliverySummary['status'];
  readonly external_ack_id: string | null;
  readonly http_status_code: number | null;
  readonly error_code: string | null;
  readonly idempotency_key?: string | null;
  readonly entity_type?: string | null;
  readonly entity_id?: string | null;
  readonly contains_pii?: boolean | null;
  readonly trace_id?: string | null;
  readonly correlation_id?: string | null;
  readonly attempt_count?: number | null;
  readonly record_count?: number | null;
  readonly payload_sha256?: string | null;
  readonly error_detail?: string | null;
  readonly outbound_payload_uri?: string | null;
  readonly payload_hot_ref?: string | null;
  readonly payload_read_source?: string | null;
  readonly request_payload_json?: Readonly<Record<string, unknown>> | null;
  readonly response_payload_json?: Readonly<Record<string, unknown>> | null;
  readonly created_at_utc?: string | null;
  readonly delivered_at_utc?: string | null;
}): LineageDeliverySummary {
  return {
    id: d.id,
    targetSystem: d.target_system,
    transport: d.transport,
    status: d.status,
    externalAckId: d.external_ack_id,
    httpStatusCode: d.http_status_code,
    errorCode: d.error_code,
    idempotencyKey: d.idempotency_key ?? null,
    entityType: d.entity_type ?? null,
    entityId: d.entity_id ?? null,
    containsPii: d.contains_pii ?? null,
    traceId: d.trace_id ?? null,
    correlationId: d.correlation_id ?? null,
    attemptCount: d.attempt_count ?? null,
    recordCount: d.record_count ?? null,
    payloadSha256: d.payload_sha256 ?? null,
    errorDetail: d.error_detail ?? null,
    outboundPayloadUri: d.outbound_payload_uri ?? null,
    payloadHotRef: d.payload_hot_ref ?? null,
    payloadReadSource: d.payload_read_source ?? null,
    requestPayloadJson: d.request_payload_json ?? null,
    responsePayloadJson: d.response_payload_json ?? null,
    createdAtUtc: d.created_at_utc ?? null,
    deliveredAtUtc: d.delivered_at_utc ?? null,
  };
}

export function mapLineageBatch(
  b: ReturnType<typeof LineageBatchSummaryWireSchema.parse>,
): LineageBatchSummary {
  return {
    id: b.id,
    hesVendor: b.hes_vendor,
    bronzeUri: b.bronze_uri,
    bronzeSha256: b.bronze_sha256,
    silverUri: b.silver_uri,
    status: b.status,
    rawRowCount: b.raw_row_count,
    validRowCount: b.valid_row_count,
    quarantinedRowCount: b.quarantined_row_count,
  };
}

export function mapLineageTrace(
  t: ReturnType<typeof LineageTraceItemWireSchema.parse>,
): LineageTraceItem {
  return {
    traceId: t.trace_id,
    parentTraceId: t.parent_trace_id,
    originalTraceId: t.original_trace_id,
    correlationId: t.correlation_id,
    status: t.status,
    primaryLayer: t.primary_layer,
    replayCount: t.replay_count,
    createdAt: t.created_at,
  };
}

export function mapWorkflowLinkNode(
  item: ReturnType<typeof WorkflowLinkNodeWireSchema.parse>,
): WorkflowLinkNode {
  return {
    id: item.id,
    moduleName: item.module_name,
    rootWorkflowId: item.root_workflow_id,
    parentWorkflowId: item.parent_workflow_id,
    parentWorkflowType: item.parent_workflow_type,
    parentDisplayName: item.parent_display_name ?? null,
    parentTriggerLabel: item.parent_trigger_label ?? null,
    childWorkflowId: item.child_workflow_id ?? null,
    childWorkflowType: item.child_workflow_type ?? null,
    childDisplayName: item.child_display_name ?? null,
    childTriggerLabel: item.child_trigger_label ?? null,
    linkKind: item.link_kind,
    status: item.status,
    correlationKey: item.correlation_key,
    secondaryKey: item.secondary_key ?? null,
    itemLabel: item.item_label ?? null,
    waitingOnLabel: item.waiting_on_label ?? null,
    rootTraceId: item.root_trace_id ?? null,
    childTraceId: item.child_trace_id ?? null,
    connectionId: item.connection_id ?? null,
    vendor: item.vendor ?? null,
    expiresAtUtc: item.expires_at_utc ?? null,
    linkedAtUtc: item.linked_at_utc ?? null,
    completedAtUtc: item.completed_at_utc ?? null,
    createdAtUtc: item.created_at_utc,
    updatedAtUtc: item.updated_at_utc,
  };
}

export function parseEntityRecordsResponse(
  raw: Result<unknown, ApiProblem>,
  endpoint: string,
  logger?: FrontendLoggerPort,
): Result<DataEntityRecordsPage, ApiProblem> {
  return parseAndMapResult(
    raw,
    DataEntityRecordsWireSchema,
    (w) => ({
      entityKey: w.entity_key,
      label: w.label,
      totalCount: w.total_count,
      limit: w.limit,
      offset: w.offset,
      piiMasked: w.pii_masked,
      columns: w.columns.map((c) => mapColumnSchema(c)),
      rows: w.rows,
    }),
    endpoint,
    logger,
  );
}

export function parseEntityRecordDetailResponse(
  raw: Result<unknown, ApiProblem>,
  endpoint: string,
  logger?: FrontendLoggerPort,
): Result<DataEntityRecordDetail, ApiProblem> {
  return parseAndMapResult(
    raw,
    DataEntityRecordDetailWireSchema,
    (w) => ({
      entityKey: w.entity_key,
      recordId: w.record_id,
      piiMasked: w.pii_masked,
      columns: w.columns.map((c) => mapColumnSchema(c)),
      data: w.data,
      lineage: {
        contextItems: w.lineage.context_items.map((item) => ({
          key: item.key,
          label: item.label,
          value: item.value,
          targetEntityKey: item.target_entity_key ?? null,
          targetRecordId: item.target_record_id ?? null,
          searchEntityKey: item.search_entity_key ?? null,
          searchQuery: item.search_query ?? null,
        })),
        rawEvent: w.lineage.raw_event ? mapRawEventLineage(w.lineage.raw_event) : null,
        batches: w.lineage.batches.map((b) => mapLineageBatch(b)),
        deliveries: w.lineage.deliveries.map((d) => mapLineageDelivery(d)),
        gemEntries: w.lineage.gem_entries.map((g) => ({
          externalSystem: g.external_system,
          externalId: g.external_id,
          entityType: g.entity_type,
        })),
        traces: w.lineage.traces.map((t) => mapLineageTrace(t)),
        workflowId: w.lineage.workflow_id ?? null,
      },
    }),
    endpoint,
    logger,
  );
}

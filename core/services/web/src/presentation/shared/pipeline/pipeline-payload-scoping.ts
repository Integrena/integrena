import type { DataRecordRawEventLineage, LineageDeliverySummary } from '../../../domain';

export interface ScopedPayloadResult {
  readonly displayed: Record<string, unknown> | null;
  readonly hasRecordSlice: boolean;
  readonly totalBatchItems: number;
}

const INBOUND_ERROR_STATUSES: ReadonlySet<string> = new Set([
  'FAILED',
  'QUARANTINED',
  'REJECTED_UNMAPPED_ROUTE',
  'REJECTED',
]);

export function isInboundErrorStatus(status: string): boolean {
  return INBOUND_ERROR_STATUSES.has(status.toUpperCase());
}

function isRecordObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function scopeInboundBatchPayload(
  rawEvent: DataRecordRawEventLineage | null | undefined,
  recordFocusId: string | null | undefined,
  recordFocusExternalId: string | null | undefined,
  showFullBatch: boolean,
): ScopedPayloadResult {
  const req = rawEvent?.requestPayloadJson;
  if (!req) {
    return { displayed: null, hasRecordSlice: false, totalBatchItems: 0 };
  }
  const events = Array.isArray(req['events']) ? req['events'] : null;
  if (!events || (!recordFocusId && !recordFocusExternalId)) {
    return { displayed: req, hasRecordSlice: false, totalBatchItems: events ? events.length : 0 };
  }
  const matched = events.find((item) => {
    if (!isRecordObject(item)) return false;
    const extId = item['externalEventId'] ?? item['external_event_id'] ?? item['id'];
    const recId = item['meterEventId'] ?? item['recordId'] ?? item['id'];
    return (
      (recordFocusExternalId && extId === recordFocusExternalId) ||
      (recordFocusId && (recId === recordFocusId || extId === recordFocusId))
    );
  });
  if (!matched || !isRecordObject(matched)) {
    return { displayed: req, hasRecordSlice: false, totalBatchItems: events.length };
  }
  return {
    displayed: showFullBatch
      ? req
      : {
          batchId: req['batchId'] ?? rawEvent?.correlationId ?? null,
          sourceTopic: req['sourceTopic'] ?? req['topic'] ?? null,
          record: matched,
        },
    hasRecordSlice: events.length > 1,
    totalBatchItems: events.length,
  };
}

export function scopeOutboundBatchRequest(
  active: LineageDeliverySummary | null,
  recordFocusId: string | null | undefined,
  recordFocusExternalId: string | null | undefined,
  showFullBatchRequest: boolean,
): ScopedPayloadResult {
  const req = active?.requestPayloadJson;
  if (!req) {
    return { displayed: null, hasRecordSlice: false, totalBatchItems: 0 };
  }
  const batchItems = Array.isArray(req['outages'])
    ? req['outages']
    : Array.isArray(req['events'])
      ? req['events']
      : Array.isArray(req['meterEvents'])
        ? req['meterEvents']
        : null;
  if (!batchItems || (!recordFocusId && !recordFocusExternalId)) {
    return {
      displayed: req,
      hasRecordSlice: false,
      totalBatchItems: batchItems ? batchItems.length : 0,
    };
  }
  const matched = batchItems.find((item) => {
    if (!isRecordObject(item)) return false;
    const itemId =
      item['meterEventId'] ?? item['meter_event_id'] ?? item['outageId'] ?? item['id'];
    const itemExtId =
      item['externalEventId'] ?? item['external_event_id'] ?? item['externalOutageId'];
    return (
      (recordFocusId && (itemId === recordFocusId || itemExtId === recordFocusId)) ||
      (recordFocusExternalId && itemExtId === recordFocusExternalId)
    );
  });
  if (!matched || !isRecordObject(matched)) {
    return { displayed: req, hasRecordSlice: false, totalBatchItems: batchItems.length };
  }
  return {
    displayed: showFullBatchRequest
      ? req
      : {
          clusterRefId: req['clusterRefId'] ?? active?.entityId ?? null,
          correlationId: req['correlationId'] ?? active?.correlationId ?? null,
          batchCount: batchItems.length,
          record: matched,
        },
    hasRecordSlice: batchItems.length > 1,
    totalBatchItems: batchItems.length,
  };
}

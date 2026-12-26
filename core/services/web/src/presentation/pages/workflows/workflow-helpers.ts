import type { FacetedFilterOption } from '@integrena/ui';
import {
  type LineageBatchSummary,
  ReplayStage,
  ReplayTargetType,
  type WorkflowCatalogItem,
  type WorkflowExecutionDetail,
  WorkflowExecutionStatus,
  type WorkflowExecutionStatusValue,
  WorkflowTriggerKind,
  type WorkflowTriggerKindValue,
} from '../../../domain';
import type { ReplaySeed } from '../../shared';

export const ALL_WORKFLOW_FILTER = '__ALL__';

export const WORKFLOW_STATUS_VALUES: readonly WorkflowExecutionStatusValue[] = [
  WorkflowExecutionStatus.RUNNING,
  WorkflowExecutionStatus.COMPLETED,
  WorkflowExecutionStatus.FAILED,
  WorkflowExecutionStatus.CANCELED,
  WorkflowExecutionStatus.TERMINATED,
  WorkflowExecutionStatus.CONTINUED_AS_NEW,
  WorkflowExecutionStatus.TIMED_OUT,
  WorkflowExecutionStatus.UNKNOWN,
];

export function parseWorkflowStatusFilter(value: string): WorkflowExecutionStatusValue | undefined {
  if (value === ALL_WORKFLOW_FILTER) return undefined;
  return WORKFLOW_STATUS_VALUES.find((status) => status === value);
}

export function collectWorkflowTagOptions(
  catalogItems: readonly WorkflowCatalogItem[],
): readonly FacetedFilterOption[] {
  const seen = new Set<string>();
  const tags: string[] = [];
  for (const item of catalogItems) {
    for (const raw of item.tags) {
      const normalized = raw.trim().toLowerCase();
      if (normalized && !seen.has(normalized)) {
        seen.add(normalized);
        tags.push(normalized);
      }
    }
  }
  tags.sort((a, b) => a.localeCompare(b));
  return tags.map((tag) => ({ value: tag, label: tag }));
}

export function workflowHasTag(tags: readonly string[], tag: string): boolean {
  const normalized = tag.trim().toLowerCase();
  return tags.some((item) => item.trim().toLowerCase() === normalized);
}

export const TRIGGER_FACET_OPTIONS: readonly FacetedFilterOption[] = [
  { value: WorkflowTriggerKind.STREAM, label: 'Stream' },
  { value: WorkflowTriggerKind.SCHEDULED, label: 'Scheduled' },
  { value: WorkflowTriggerKind.WEBHOOK, label: 'Webhook' },
  { value: WorkflowTriggerKind.EVENT, label: 'Event' },
  { value: WorkflowTriggerKind.MANUAL, label: 'On-Demand' },
];

export function formatTriggerKindLabel(kind: WorkflowTriggerKindValue): string {
  switch (kind) {
    case WorkflowTriggerKind.STREAM:
      return 'Stream';
    case WorkflowTriggerKind.SCHEDULED:
      return 'Scheduled';
    case WorkflowTriggerKind.MANUAL:
      return 'On-Demand';
    case WorkflowTriggerKind.WEBHOOK:
      return 'Webhook';
    case WorkflowTriggerKind.EVENT:
      return 'Event';
  }
}

export function resolveDefaultWorkflowReplaySeed(
  detail: WorkflowExecutionDetail | undefined,
  linkedBatches: readonly LineageBatchSummary[],
): ReplaySeed | null {
  if (!detail) return null;
  const baseMeta = {
    correlationId: detail.correlationId ?? null,
    originalTraceId: detail.traceId ?? null,
  };
  const firstBatch = linkedBatches[0];
  if (firstBatch) {
    return {
      targetId: firstBatch.id,
      targetType: ReplayTargetType.BATCH,
      targetStage: ReplayStage.STAGE_1_BRONZE_RAW,
      ...baseMeta,
    };
  }
  const firstDelivery = detail.deliveries?.[0];
  if (firstDelivery) {
    return {
      targetId: firstDelivery.id,
      targetType: ReplayTargetType.RECORD,
      targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
      correlationId: firstDelivery.correlationId ?? baseMeta.correlationId,
      originalTraceId: firstDelivery.traceId ?? baseMeta.originalTraceId,
    };
  }
  if (detail.rawEvent) {
    return {
      targetId: detail.rawEvent.id,
      targetType: ReplayTargetType.RECORD,
      targetStage: ReplayStage.STAGE_1_BRONZE_RAW,
      ...baseMeta,
    };
  }
  return null;
}

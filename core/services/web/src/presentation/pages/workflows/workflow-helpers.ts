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
import {
  buildWorkflowDefinitionTarget,
  type CockpitNavigateFn,
  type CockpitNavTarget,
  type ReplaySeed,
} from '../../shared';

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
  { value: WorkflowTriggerKind.API, label: 'API' },
  { value: WorkflowTriggerKind.WEBHOOK, label: 'Webhook' },
  { value: WorkflowTriggerKind.STREAM, label: 'Stream' },
  { value: WorkflowTriggerKind.SCHEDULED, label: 'Scheduled' },
  { value: WorkflowTriggerKind.MANUAL, label: 'Manual' },
  { value: WorkflowTriggerKind.REPLAY, label: 'Replay' },
  { value: WorkflowTriggerKind.EVENT, label: 'Event' },
];

export function formatTriggerKindLabel(kind: WorkflowTriggerKindValue): string {
  switch (kind) {
    case WorkflowTriggerKind.API:
      return 'API';
    case WorkflowTriggerKind.WEBHOOK:
      return 'Webhook';
    case WorkflowTriggerKind.STREAM:
      return 'Stream';
    case WorkflowTriggerKind.SCHEDULED:
      return 'Scheduled';
    case WorkflowTriggerKind.MANUAL:
      return 'Manual';
    case WorkflowTriggerKind.REPLAY:
      return 'Replay';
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
      targetStage: ReplayStage.INGRESS,
      ...baseMeta,
    };
  }
  const firstDelivery = detail.deliveries?.[0];
  if (firstDelivery) {
    return {
      targetId: firstDelivery.id,
      targetType: ReplayTargetType.RECORD,
      targetStage: ReplayStage.EGRESS,
      correlationId: firstDelivery.correlationId ?? baseMeta.correlationId,
      originalTraceId: firstDelivery.traceId ?? baseMeta.originalTraceId,
    };
  }
  if (detail.rawEvent) {
    const isQuarantined =
      detail.rawEvent.status === 'QUARANTINED' || detail.rawEvent.status === 'FAILED';
    return {
      targetId: detail.rawEvent.id,
      targetType: ReplayTargetType.RAW_EVENT,
      targetStage: isQuarantined ? ReplayStage.QUARANTINE : ReplayStage.INGRESS,
      ...baseMeta,
    };
  }
  return null;
}

export interface WorkflowDetailConnectionScope {
  readonly connectionId: string;
  readonly entityId: string;
}

export function resolveWorkflowDetailBackButton(params: {
  readonly detail: WorkflowExecutionDetail | undefined;
  readonly connectionScope?: WorkflowDetailConnectionScope;
  readonly onNavigate: CockpitNavigateFn;
}): { readonly label: string; readonly onClick: () => void } {
  const { detail, connectionScope, onNavigate } = params;
  if (connectionScope) {
    return {
      label: 'Back to Entity Runs',
      onClick: () =>
        onNavigate({
          to: '/connections/$connectionId/entities/$entityId',
          connectionId: connectionScope.connectionId,
          entityId: connectionScope.entityId,
          tab: 'runs',
        }),
    };
  }
  if (detail) {
    const defTarget = buildWorkflowDefinitionTarget(
      detail.summary.workflowType,
      detail.summary.workflowId,
    );
    return {
      label: `Back to ${detail.summary.displayName ?? detail.summary.workflowType}`,
      onClick: () =>
        onNavigate(
          defTarget.to === '/workflows/definitions/$workflowType'
            ? { ...defTarget, tab: 'runs' }
            : defTarget,
        ),
    };
  }
  return {
    label: 'Back to Workflows',
    onClick: () => onNavigate({ to: '/workflows' }),
  };
}

export function buildWorkflowRunRecordTarget(params: {
  readonly workflowId: string;
  readonly entityKey: string;
  readonly recordId: string;
  readonly connectionScope?: WorkflowDetailConnectionScope;
}): CockpitNavTarget {
  const { workflowId, entityKey, recordId, connectionScope } = params;
  if (connectionScope) {
    return {
      to: '/connections/$connectionId/entities/$entityId/runs/$workflowId/records/$recordId',
      connectionId: connectionScope.connectionId,
      entityId: connectionScope.entityId,
      workflowId,
      recordId,
    };
  }
  return {
    to: '/workflows/$workflowId/records/$entityKey/$recordId',
    workflowId,
    entityKey,
    recordId,
  };
}

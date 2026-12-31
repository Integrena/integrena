import {
  type WorkflowExecutionSummary,
  WorkflowLinkKind,
  type WorkflowLinkNode,
  WorkflowLinkStatus,
  WorkflowTriggerKind,
} from '../../../domain';
import { formatTriggerKindLabel } from './workflow-helpers';
import { formatWorkflowLinkDisplayName } from './WorkflowLinkNodeRow';

export interface WorkflowRunRow {
  readonly rowId: string;
  readonly workflowId: string | null;
  readonly workflowType: string;
  readonly displayName: string;
  readonly subtitle?: string | null;
  readonly relationBadge?: 'Parent' | null;
  readonly tags: readonly string[];
  readonly taskQueue?: string | null;
  readonly triggerLabel: string;
  readonly status: string | null;
  readonly recordsSummary?: string | null;
  readonly startTimeUtc: string | null;
  readonly executionDurationMs?: number | null;
  readonly expiresAtUtc?: string | null;
}

export function mapExecutionSummaryToRunRow(run: WorkflowExecutionSummary): WorkflowRunRow {
  return {
    rowId: `${run.workflowId}-${run.runId}`,
    workflowId: run.workflowId,
    workflowType: run.workflowType,
    displayName: run.displayName ?? run.workflowType,
    subtitle: run.targetSummary ?? null,
    relationBadge: null,
    tags: run.tags,
    taskQueue: run.taskQueue,
    triggerLabel: run.triggerLabel ?? formatTriggerKindLabel(WorkflowTriggerKind.EVENT),
    status: run.status,
    recordsSummary: run.recordsSummary ?? null,
    startTimeUtc: run.startTimeUtc ?? null,
    executionDurationMs: run.executionDurationMs ?? null,
    expiresAtUtc: null,
  };
}

export function mapWorkflowLinkToRunRow(
  link: WorkflowLinkNode,
  relation: 'parent' | 'child',
): WorkflowRunRow {
  if (relation === 'parent') {
    return {
      rowId: `parent:${link.id}`,
      workflowId: link.parentWorkflowId,
      workflowType: link.parentWorkflowType,
      displayName: formatWorkflowLinkDisplayName(link.parentDisplayName, link.parentWorkflowType),
      subtitle: link.itemLabel,
      relationBadge: 'Parent',
      tags: [],
      taskQueue: null,
      triggerLabel: link.parentTriggerLabel ?? formatTriggerKindLabel(WorkflowTriggerKind.API),
      status: null,
      recordsSummary: null,
      startTimeUtc: link.createdAtUtc,
      executionDurationMs: null,
      expiresAtUtc: null,
    };
  }
  const isWaiting = link.status === WorkflowLinkStatus.WAITING;
  const isReplay = link.linkKind === WorkflowLinkKind.REPLAY;
  const displayName = isWaiting
    ? link.waitingOnLabel
      ? `Waiting on ${link.waitingOnLabel}`
      : 'Waiting for async callback'
    : formatWorkflowLinkDisplayName(
        link.childDisplayName ?? link.parentDisplayName,
        link.childWorkflowType ?? link.parentWorkflowType,
      );
  return {
    rowId: link.id,
    workflowId: link.childWorkflowId,
    workflowType: link.childWorkflowType ?? link.parentWorkflowType,
    displayName,
    subtitle: link.itemLabel,
    relationBadge: null,
    tags: [],
    taskQueue: null,
    triggerLabel: isReplay
      ? formatTriggerKindLabel(WorkflowTriggerKind.REPLAY)
      : (link.childTriggerLabel ?? formatTriggerKindLabel(WorkflowTriggerKind.STREAM)),
    status: link.status,
    recordsSummary: null,
    startTimeUtc: link.completedAtUtc ?? link.linkedAtUtc ?? link.createdAtUtc,
    executionDurationMs: null,
    expiresAtUtc: link.expiresAtUtc,
  };
}

import type {
  WorkflowCatalogItem,
  WorkflowExecutionStatusValue,
  WorkflowTriggerKindValue,
} from '../../../domain';

export interface WorkflowCatalogDirectoryNode {
  readonly kind: 'directory';
  readonly id: string;
  readonly groupKey: string;
  readonly label: string;
  readonly children: readonly WorkflowCatalogItem[];
  readonly tags: readonly string[];
  readonly triggerKinds: readonly WorkflowTriggerKindValue[];
  readonly totalWaitingCount: number;
  readonly latestRunStatus: WorkflowExecutionStatusValue | null;
  readonly latestRunStartedAtUtc: string | null;
  readonly activeScheduleCount: number;
  readonly nextScheduledRunUtc: string | null;
}

export interface WorkflowCatalogFileNode {
  readonly kind: 'file';
  readonly id: string;
  readonly item: WorkflowCatalogItem;
}

export type WorkflowCatalogTreeNode = WorkflowCatalogDirectoryNode | WorkflowCatalogFileNode;

export function workflowCatalogItemKey(item: WorkflowCatalogItem): string {
  return item.connectionEntityId
    ? `${item.workflowType}:${item.connectionEntityId}`
    : item.workflowType;
}

function collectUniqueTags(items: readonly WorkflowCatalogItem[]): readonly string[] {
  const seen = new Set<string>();
  const tags: string[] = [];
  for (const item of items) {
    for (const tag of item.tags) {
      if (!seen.has(tag)) {
        seen.add(tag);
        tags.push(tag);
      }
    }
  }
  return tags;
}

function collectUniqueTriggers(
  items: readonly WorkflowCatalogItem[],
): readonly WorkflowTriggerKindValue[] {
  const seen = new Set<WorkflowTriggerKindValue>();
  const triggers: WorkflowTriggerKindValue[] = [];
  for (const item of items) {
    for (const kind of item.triggerKinds) {
      if (!seen.has(kind)) {
        seen.add(kind);
        triggers.push(kind);
      }
    }
  }
  return triggers;
}

function resolveLatestRun(items: readonly WorkflowCatalogItem[]): {
  readonly status: WorkflowExecutionStatusValue | null;
  readonly startedAtUtc: string | null;
} {
  let latestStatus: WorkflowExecutionStatusValue | null = null;
  let latestStarted: string | null = null;
  for (const item of items) {
    if (!item.latestRunStatus) continue;
    if (
      latestStarted === null ||
      (item.latestRunStartedAtUtc !== null && item.latestRunStartedAtUtc > latestStarted)
    ) {
      latestStatus = item.latestRunStatus;
      latestStarted = item.latestRunStartedAtUtc;
    }
  }
  return { status: latestStatus, startedAtUtc: latestStarted };
}

function resolveEarliestNextRun(items: readonly WorkflowCatalogItem[]): string | null {
  let earliest: string | null = null;
  for (const item of items) {
    if (!item.nextScheduledRunUtc) continue;
    if (earliest === null || item.nextScheduledRunUtc < earliest) {
      earliest = item.nextScheduledRunUtc;
    }
  }
  return earliest;
}

export function buildWorkflowCatalogTree(
  items: readonly WorkflowCatalogItem[],
): readonly WorkflowCatalogTreeNode[] {
  const grouped = new Map<string, WorkflowCatalogItem[]>();
  const orderedKeys: Array<{ readonly kind: 'directory'; readonly key: string } | { readonly kind: 'file'; readonly item: WorkflowCatalogItem }> = [];

  for (const item of items) {
    const groupKey = item.flowGroupKey?.trim() || null;
    if (!groupKey) {
      orderedKeys.push({ kind: 'file', item });
      continue;
    }
    const existing = grouped.get(groupKey);
    if (existing) {
      existing.push(item);
    } else {
      grouped.set(groupKey, [item]);
      orderedKeys.push({ kind: 'directory', key: groupKey });
    }
  }

  const nodes: WorkflowCatalogTreeNode[] = [];
  for (const entry of orderedKeys) {
    if (entry.kind === 'file') {
      nodes.push({
        kind: 'file',
        id: workflowCatalogItemKey(entry.item),
        item: entry.item,
      });
      continue;
    }
    const children = [...(grouped.get(entry.key) ?? [])].sort((a, b) => {
      const orderDiff = (a.stepOrder ?? 0) - (b.stepOrder ?? 0);
      if (orderDiff !== 0) return orderDiff;
      return a.displayName.localeCompare(b.displayName);
    });
    const label = children.find((c) => c.flowGroupLabel?.trim())?.flowGroupLabel?.trim() ?? entry.key;
    const totalWaitingCount = children.reduce(
      (sum, child) => sum + (child.waitingLinksCount ?? 0),
      0,
    );
    const latest = resolveLatestRun(children);
    const activeScheduleCount = children.reduce(
      (sum, child) => sum + child.activeScheduleCount,
      0,
    );
    const nextScheduledRunUtc = resolveEarliestNextRun(children);
    nodes.push({
      kind: 'directory',
      id: `group:${entry.key}`,
      groupKey: entry.key,
      label,
      children,
      tags: collectUniqueTags(children),
      triggerKinds: collectUniqueTriggers(children),
      totalWaitingCount,
      latestRunStatus: latest.status,
      latestRunStartedAtUtc: latest.startedAtUtc,
      activeScheduleCount,
      nextScheduledRunUtc,
    });
  }
  return nodes;
}

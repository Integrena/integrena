import { Button, StatusBadge } from '@integrena/ui';
import { ArrowUpRight, ChevronDown, ChevronRight, CornerDownRight, GitBranch } from 'lucide-react';
import React, { useState } from 'react';
import { useWorkflowLinks } from '../../../application';
import {
  type WorkflowExecutionStatusValue,
  WorkflowLinkStatus,
  type WorkflowLinkStatusValue,
} from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, mapOpsStatusTone } from '../../shared';
import { WorkflowLinkNodeRow } from './WorkflowLinkNodeRow';

export interface WorkflowLinksTreePanelProps {
  readonly workflowId: string;
  readonly currentDisplayName: string;
  readonly currentStatus: WorkflowExecutionStatusValue;
  readonly onNavigate: CockpitNavigateFn;
}

const LINK_TREE_PAGE_SIZE = 20;

const STATUS_FILTERS: readonly {
  readonly status: WorkflowLinkStatusValue;
  readonly label: string;
  readonly countKey: 'waiting' | 'running' | 'completed' | 'failed' | 'expired' | 'lateSuppressed';
}[] = [
  { status: WorkflowLinkStatus.WAITING, label: 'Waiting', countKey: 'waiting' },
  { status: WorkflowLinkStatus.RUNNING, label: 'Running', countKey: 'running' },
  { status: WorkflowLinkStatus.COMPLETED, label: 'Completed', countKey: 'completed' },
  { status: WorkflowLinkStatus.FAILED, label: 'Failed', countKey: 'failed' },
  { status: WorkflowLinkStatus.EXPIRED, label: 'Expired', countKey: 'expired' },
  { status: WorkflowLinkStatus.LATE_SUPPRESSED, label: 'Late Suppressed', countKey: 'lateSuppressed' },
];

export function WorkflowLinksTreePanel({
  workflowId,
  currentDisplayName,
  currentStatus,
  onNavigate,
}: WorkflowLinksTreePanelProps): React.JSX.Element | null {
  const [expanded, setExpanded] = useState(true);
  const [statusFilter, setStatusFilter] = useState<WorkflowLinkStatusValue | undefined>(undefined);

  const linksQuery = useWorkflowLinks({
    workflowId,
    status: statusFilter,
    limit: LINK_TREE_PAGE_SIZE,
  });
  const tree = linksQuery.data;

  if (linksQuery.problem) {
    return (
      <ApiProblemBanner problem={linksQuery.problem} onRetry={() => void linksQuery.refetch()} />
    );
  }
  if (!tree || (!tree.parentLink && tree.counts.total === 0)) {
    return null;
  }
  const parentLink = tree.parentLink;
  const childAriaLevel = parentLink ? 3 : 2;

  return (
    <section
      aria-label="Connected workflow runs"
      className="rounded-lg border border-border bg-card shadow-2xs"
    >
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border/70 px-4 py-2.5">
        <button
          type="button"
          onClick={() => setExpanded((prev) => !prev)}
          aria-expanded={expanded}
          className="flex items-center gap-2 text-sm font-semibold text-foreground hover:text-brand-ink"
        >
          {expanded ? (
            <ChevronDown aria-hidden="true" className="h-4 w-4 text-muted-foreground" />
          ) : (
            <ChevronRight aria-hidden="true" className="h-4 w-4 text-muted-foreground" />
          )}
          <GitBranch aria-hidden="true" className="h-4 w-4 text-brand-ink" />
          <span>Connected Workflows</span>
          {tree.counts.total > 0 ? (
            <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-xs font-medium text-muted-foreground">
              {tree.counts.total}
            </span>
          ) : null}
        </button>

        {tree.counts.total > 0 ? (
          <div className="flex flex-wrap items-center gap-1.5">
            {STATUS_FILTERS.map((entry) => {
              const count = tree.counts[entry.countKey];
              if (count === 0 && statusFilter !== entry.status) return null;
              const isSelected = statusFilter === entry.status;
              return (
                <Button
                  key={entry.status}
                  type="button"
                  size="xs"
                  variant={isSelected ? 'secondary' : 'outline'}
                  aria-pressed={isSelected}
                  className="h-6 px-2 text-xs"
                  onClick={() =>
                    setStatusFilter((prev) => (prev === entry.status ? undefined : entry.status))
                  }
                >
                  {`${entry.label} (${count})`}
                </Button>
              );
            })}
          </div>
        ) : null}
      </div>

      {expanded ? (
        <div role="tree" aria-label="Workflow run hierarchy" className="space-y-1 p-3 text-xs">
          {parentLink ? (
            <div role="treeitem" aria-level={1}>
              <button
                type="button"
                onClick={() =>
                  onNavigate({
                    to: '/workflows/$workflowId',
                    workflowId: parentLink.parentWorkflowId,
                  })
                }
                className="flex w-full items-center justify-between gap-2 rounded-md px-2.5 py-2 text-left hover:bg-muted/50"
              >
                <div className="flex min-w-0 items-center gap-2">
                  <span className="rounded bg-muted px-1.5 py-0.5 font-mono text-[0.6875rem] text-muted-foreground">
                    Parent
                  </span>
                  <span className="truncate font-semibold text-brand-ink">
                    {parentLink.parentWorkflowType}
                  </span>
                  <span className="truncate font-mono text-muted-foreground">
                    {parentLink.parentWorkflowId}
                  </span>
                </div>
                <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
              </button>
            </div>
          ) : null}

          <div
            role="treeitem"
            aria-level={parentLink ? 2 : 1}
            className={`flex items-center justify-between gap-2 rounded-md border border-brand-ink/25 bg-brand-ink/5 px-2.5 py-2 ${
              parentLink ? 'ml-6' : ''
            }`}
          >
            <div className="flex min-w-0 items-center gap-2">
              {parentLink ? (
                <CornerDownRight aria-hidden="true" className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
              ) : null}
              <span className="truncate font-semibold text-foreground">{currentDisplayName}</span>
              <span className="rounded bg-brand-ink/10 px-1.5 py-0.5 text-[0.625rem] font-semibold uppercase text-brand-ink">
                Viewing
              </span>
            </div>
            <StatusBadge label={currentStatus} tone={mapOpsStatusTone(currentStatus)} />
          </div>

          {tree.items.length > 0 ? (
            <div role="group" className="ml-6 space-y-1 border-l-2 border-border/70 pl-3 pt-1">
              {tree.items.map((link) => (
                <WorkflowLinkNodeRow
                  key={link.id}
                  link={link}
                  asTreeItem
                  ariaLevel={childAriaLevel}
                  onNavigate={onNavigate}
                />
              ))}
              {linksQuery.hasNextPage ? (
                <div className="pt-1">
                  <Button
                    type="button"
                    variant="outline"
                    size="xs"
                    disabled={linksQuery.isFetchingNextPage}
                    onClick={() => void linksQuery.fetchNextPage()}
                  >
                    {`Load ${LINK_TREE_PAGE_SIZE} more`}
                  </Button>
                </div>
              ) : null}
            </div>
          ) : statusFilter ? (
            <div className="ml-6 border-l-2 border-border/70 py-2 pl-3 text-xs text-muted-foreground">
              {`No linked runs match status "${statusFilter}".`}
            </div>
          ) : null}
        </div>
      ) : null}
    </section>
  );
}

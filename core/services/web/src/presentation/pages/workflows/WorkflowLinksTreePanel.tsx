import { Button, type FacetedFilterOption } from '@integrena/ui';
import React, { useMemo, useState } from 'react';
import { useWorkflowLinks } from '../../../application';
import { WorkflowLinkStatus, type WorkflowLinkStatusValue } from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn } from '../../shared';
import { mapWorkflowLinkToRunRow, type WorkflowRunRow } from './workflow-run-columns';
import { WorkflowRunsTable } from './WorkflowRunsTable';

export interface WorkflowLinksTreePanelProps {
  readonly workflowId: string;
  readonly onNavigate: CockpitNavigateFn;
}

const LINK_TREE_PAGE_SIZE = 20;

const LINK_STATUS_OPTIONS: readonly {
  readonly status: WorkflowLinkStatusValue;
  readonly label: string;
  readonly countKey:
    | 'waiting'
    | 'running'
    | 'completed'
    | 'failed'
    | 'expired'
    | 'cancelled'
    | 'lateSuppressed';
}[] = [
  { status: WorkflowLinkStatus.WAITING, label: 'Waiting', countKey: 'waiting' },
  { status: WorkflowLinkStatus.RUNNING, label: 'Running', countKey: 'running' },
  { status: WorkflowLinkStatus.COMPLETED, label: 'Completed', countKey: 'completed' },
  { status: WorkflowLinkStatus.FAILED, label: 'Failed', countKey: 'failed' },
  { status: WorkflowLinkStatus.EXPIRED, label: 'Expired', countKey: 'expired' },
  { status: WorkflowLinkStatus.CANCELLED, label: 'Cancelled', countKey: 'cancelled' },
  {
    status: WorkflowLinkStatus.LATE_SUPPRESSED,
    label: 'Late Suppressed',
    countKey: 'lateSuppressed',
  },
];

function singleSelectLinkStatus(
  next: Set<string>,
  current: WorkflowLinkStatusValue | undefined,
): WorkflowLinkStatusValue | undefined {
  if (next.size === 0) return undefined;
  for (const val of next) {
    if (val !== current) return val as WorkflowLinkStatusValue;
  }
  const first = Array.from(next)[0];
  return first ? (first as WorkflowLinkStatusValue) : undefined;
}

export function WorkflowLinksTreePanel({
  workflowId,
  onNavigate,
}: WorkflowLinksTreePanelProps): React.JSX.Element | null {
  const [statusFilter, setStatusFilter] = useState<WorkflowLinkStatusValue | undefined>(undefined);
  const [searchQuery, setSearchQuery] = useState<string>('');

  const linksQuery = useWorkflowLinks({
    workflowId,
    status: statusFilter,
    limit: LINK_TREE_PAGE_SIZE,
  });
  const tree = linksQuery.data;

  const statusFacetOptions = useMemo<readonly FacetedFilterOption[]>(() => {
    if (!tree) return [];
    return LINK_STATUS_OPTIONS.filter(
      (entry) => tree.counts[entry.countKey] > 0 || statusFilter === entry.status,
    ).map((entry) => ({
      value: entry.status,
      label: entry.label,
      count: tree.counts[entry.countKey],
    }));
  }, [statusFilter, tree]);

  const rows = useMemo<readonly WorkflowRunRow[]>(() => {
    if (!tree) return [];
    const allRows: WorkflowRunRow[] = [];
    if (tree.parentLink && !statusFilter) {
      allRows.push(mapWorkflowLinkToRunRow(tree.parentLink, 'parent'));
    }
    for (const item of tree.items) {
      allRows.push(mapWorkflowLinkToRunRow(item, 'child'));
    }
    const q = searchQuery.trim().toLowerCase();
    if (!q) return allRows;
    return allRows.filter(
      (row) =>
        row.displayName.toLowerCase().includes(q) ||
        (row.subtitle ?? '').toLowerCase().includes(q) ||
        (row.workflowId ?? '').toLowerCase().includes(q),
    );
  }, [searchQuery, statusFilter, tree]);

  if (linksQuery.problem) {
    return (
      <ApiProblemBanner problem={linksQuery.problem} onRetry={() => void linksQuery.refetch()} />
    );
  }
  if (!tree || (!tree.parentLink && tree.counts.total === 0)) {
    return null;
  }

  const hasActiveFilters = Boolean(statusFilter || searchQuery.trim());

  return (
    <div className="space-y-4">
      <WorkflowRunsTable
        rows={rows}
        isLoading={linksQuery.isLoading}
        showTagsAndQueue={false}
        showRecords={false}
        pageSize={Math.max(rows.length, LINK_TREE_PAGE_SIZE)}
        ariaLabel="Linked workflow runs"
        searchValue={searchQuery}
        onSearchChange={setSearchQuery}
        searchPlaceholder="Search workflow, item, run..."
        statusOptions={statusFacetOptions.length > 0 ? statusFacetOptions : undefined}
        selectedStatus={statusFilter ?? null}
        onStatusChange={(next) => setStatusFilter(singleSelectLinkStatus(next, statusFilter))}
        hasActiveFilters={hasActiveFilters}
        onClearFilters={() => {
          setStatusFilter(undefined);
          setSearchQuery('');
        }}
        emptyTitle="No linked runs"
        emptyDescription="Linked parent, response, and replay runs will appear here."
        noMatchesTitle="No linked runs matched."
        onNavigate={onNavigate}
      />

      {linksQuery.hasNextPage ? (
        <div>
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
  );
}

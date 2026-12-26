import {
  DataTable,
  DataTableFacetedFilter,
  type FacetedFilterOption,
} from '@integrena/ui';
import { Workflow } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useDebouncedValue, useOperatorSession, useWorkflows } from '../../../application';
import { type WorkflowCatalogItem, WorkflowExecutionStatus } from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, CursorPaginationBar } from '../../shared';
import {
  ALL_WORKFLOW_FILTER,
  collectWorkflowTagOptions,
  parseWorkflowStatusFilter,
  workflowHasTag,
} from './workflow-helpers';
import { buildWorkflowRunColumns, getWorkflowRunRowClassName } from './workflow-run-columns';

export interface WorkflowRunsTabProps {
  readonly catalogItems: readonly WorkflowCatalogItem[];
  readonly autoRefresh: boolean;
  readonly fixedWorkflowType?: string;
  readonly fixedWorkflowIdPrefix?: string;
  readonly onNavigate: CockpitNavigateFn;
}

const STATUS_FACET_OPTIONS: readonly FacetedFilterOption[] = [
  { value: WorkflowExecutionStatus.RUNNING, label: 'Running' },
  { value: WorkflowExecutionStatus.COMPLETED, label: 'Completed' },
  { value: WorkflowExecutionStatus.FAILED, label: 'Failed' },
  { value: WorkflowExecutionStatus.CANCELED, label: 'Canceled' },
  { value: WorkflowExecutionStatus.TERMINATED, label: 'Terminated' },
  { value: WorkflowExecutionStatus.TIMED_OUT, label: 'Timed Out' },
];

const QUEUE_FACET_OPTIONS: readonly FacetedFilterOption[] = [
  { value: 'critical', label: 'critical' },
  { value: 'default', label: 'default' },
  { value: 'batch', label: 'batch' },
];

function singleSelectFromSet(next: Set<string>, current: string): string {
  if (next.size === 0) return ALL_WORKFLOW_FILTER;
  for (const val of next) {
    if (val !== current) return val;
  }
  return Array.from(next)[0] ?? ALL_WORKFLOW_FILTER;
}

export function WorkflowRunsTab({
  catalogItems,
  autoRefresh,
  fixedWorkflowType,
  fixedWorkflowIdPrefix,
  onNavigate,
}: WorkflowRunsTabProps): React.JSX.Element {
  const { orgUnitId, subject } = useOperatorSession();

  const [tagFilter, setTagFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [statusFilter, setStatusFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [queueFilter, setQueueFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [workflowTypeFilter, setWorkflowTypeFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [searchPrefix, setSearchPrefix] = useState<string>('');

  const effectiveWorkflowType =
    fixedWorkflowType ??
    (workflowTypeFilter === ALL_WORKFLOW_FILTER ? undefined : workflowTypeFilter);
  const effectiveTag = fixedWorkflowType
    ? undefined
    : tagFilter === ALL_WORKFLOW_FILTER
      ? undefined
      : tagFilter;

  const debouncedPrefix = useDebouncedValue(searchPrefix.trim(), 300);
  const effectivePrefix = fixedWorkflowIdPrefix
    ? debouncedPrefix
      ? debouncedPrefix.startsWith(fixedWorkflowIdPrefix)
        ? debouncedPrefix
        : debouncedPrefix.startsWith(':') || debouncedPrefix.startsWith('-')
          ? `${fixedWorkflowIdPrefix}${debouncedPrefix}`
          : `${fixedWorkflowIdPrefix}:${debouncedPrefix}`
      : fixedWorkflowIdPrefix
    : debouncedPrefix || undefined;
  const runScopeKey = `${orgUnitId}::${subject}::${effectiveTag ?? ''}::${statusFilter}::${queueFilter}::${effectiveWorkflowType ?? ''}::${effectivePrefix ?? ''}`;
  const [runPagination, setRunPagination] = useState<{
    readonly scopeKey: string;
    readonly stack: readonly (string | undefined)[];
  }>({ scopeKey: runScopeKey, stack: [undefined] });
  const runTokenStack =
    runPagination.scopeKey === runScopeKey ? runPagination.stack : [undefined];

  const workflowsQuery = useWorkflows(
    {
      status: parseWorkflowStatusFilter(statusFilter),
      tag: effectiveTag,
      taskQueue: queueFilter === ALL_WORKFLOW_FILTER ? undefined : queueFilter,
      workflowType: effectiveWorkflowType,
      workflowIdPrefix: effectivePrefix,
      pageSize: 25,
      nextPageToken: runTokenStack[runTokenStack.length - 1],
    },
    { autoRefresh },
  );

  const runs = workflowsQuery.data?.items ?? [];
  const nextRunToken = workflowsQuery.data?.nextPageToken ?? null;

  const tagFacetOptions = useMemo<readonly FacetedFilterOption[]>(
    () => collectWorkflowTagOptions(catalogItems),
    [catalogItems],
  );

  const workflowFacetOptions = useMemo<readonly FacetedFilterOption[]>(() => {
    const items =
      tagFilter !== ALL_WORKFLOW_FILTER
        ? catalogItems.filter((item) => workflowHasTag(item.tags, tagFilter))
        : catalogItems;
    return items.map((item) => ({
      value: item.workflowType,
      label: item.displayName,
      sublabel: item.taskQueue,
    }));
  }, [catalogItems, tagFilter]);

  const hasRunFilters =
    (!fixedWorkflowType && tagFilter !== ALL_WORKFLOW_FILTER) ||
    statusFilter !== ALL_WORKFLOW_FILTER ||
    queueFilter !== ALL_WORKFLOW_FILTER ||
    (!fixedWorkflowType && workflowTypeFilter !== ALL_WORKFLOW_FILTER) ||
    searchPrefix.trim().length > 0;

  const runColumns = useMemo(() => buildWorkflowRunColumns(), []);

  const handleTagChange = (next: Set<string>): void => {
    const nextTag = singleSelectFromSet(next, tagFilter);
    setTagFilter(nextTag);
    if (nextTag !== ALL_WORKFLOW_FILTER) {
      const matchesCurrent = catalogItems.some(
        (item) => item.workflowType === workflowTypeFilter && workflowHasTag(item.tags, nextTag),
      );
      if (!matchesCurrent) setWorkflowTypeFilter(ALL_WORKFLOW_FILTER);
    }
  };

  const clearRunFilters = (): void => {
    setTagFilter(ALL_WORKFLOW_FILTER);
    setStatusFilter(ALL_WORKFLOW_FILTER);
    setQueueFilter(ALL_WORKFLOW_FILTER);
    setWorkflowTypeFilter(ALL_WORKFLOW_FILTER);
    setSearchPrefix('');
  };

  return (
    <div className="space-y-4">
      <ApiProblemBanner
        problem={workflowsQuery.problem}
        onRetry={() => void workflowsQuery.refetch()}
      />

      <DataTable
        variant="grid"
        density="comfortable"
        enableRowSelection
        columns={runColumns}
        data={runs}
        getRowId={(r) => `${r.workflowId}-${r.runId}`}
        getRowClassName={getWorkflowRunRowClassName}
        isLoading={workflowsQuery.isLoading}
        ariaLabel="Workflow execution runs"
        searchValue={searchPrefix}
        onSearchChange={setSearchPrefix}
        searchPlaceholder="Search workflow ID, target, run..."
        searchAriaLabel="Search workflow runs"
        hasActiveFilters={hasRunFilters}
        onClearFilters={clearRunFilters}
        onRowClick={(run) =>
          onNavigate({ to: '/workflows/$workflowId', workflowId: run.workflowId })
        }
        filterSlot={
          <div className="flex flex-wrap items-center gap-2">
            <DataTableFacetedFilter
              title="Status"
              options={STATUS_FACET_OPTIONS}
              selectedValues={
                statusFilter === ALL_WORKFLOW_FILTER ? new Set() : new Set([statusFilter])
              }
              onChange={(next) => setStatusFilter(singleSelectFromSet(next, statusFilter))}
            />
            {!fixedWorkflowType ? (
              <DataTableFacetedFilter
                title="Workflow"
                options={workflowFacetOptions}
                selectedValues={
                  workflowTypeFilter === ALL_WORKFLOW_FILTER
                    ? new Set()
                    : new Set([workflowTypeFilter])
                }
                onChange={(next) =>
                  setWorkflowTypeFilter(singleSelectFromSet(next, workflowTypeFilter))
                }
              />
            ) : null}
            {!fixedWorkflowType && tagFacetOptions.length > 0 ? (
              <DataTableFacetedFilter
                title="Tag"
                options={tagFacetOptions}
                selectedValues={
                  tagFilter === ALL_WORKFLOW_FILTER ? new Set() : new Set([tagFilter])
                }
                onChange={handleTagChange}
              />
            ) : null}
            <DataTableFacetedFilter
              title="Queue"
              options={QUEUE_FACET_OPTIONS}
              selectedValues={
                queueFilter === ALL_WORKFLOW_FILTER ? new Set() : new Set([queueFilter])
              }
              onChange={(next) => setQueueFilter(singleSelectFromSet(next, queueFilter))}
            />
          </div>
        }
        emptyIcon={<Workflow aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No workflow runs"
        emptyDescription="Execution runs will appear here as workflows trigger."
        noMatchesTitle="No workflow runs matched."
      />

      {runTokenStack.length > 1 || Boolean(nextRunToken) ? (
        <CursorPaginationBar
          itemCount={runs.length}
          pageNumber={runTokenStack.length}
          itemNoun="runs"
          hasPrevious={runTokenStack.length > 1}
          hasNext={Boolean(nextRunToken)}
          isFetching={workflowsQuery.isFetching}
          onPrevious={() =>
            setRunPagination({ scopeKey: runScopeKey, stack: runTokenStack.slice(0, -1) })
          }
          onNext={() => {
            if (nextRunToken) {
              setRunPagination({ scopeKey: runScopeKey, stack: [...runTokenStack, nextRunToken] });
            }
          }}
        />
      ) : null}
    </div>
  );
}

import {
  DataTable,
  DataTableFacetedFilter,
  type FacetedFilterOption,
} from '@integrena/ui';
import { Workflow } from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import { useDebouncedValue, useOperatorSession, useWorkflows } from '../../../application';
import { type WorkflowCatalogItem, WorkflowExecutionStatus } from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, CursorPaginationBar } from '../../shared';
import {
  ALL_WORKFLOW_FILTER,
  CATEGORY_FILTER_OPTIONS,
  parseWorkflowCategoryFilter,
  parseWorkflowStatusFilter,
} from './workflow-helpers';
import { buildWorkflowRunColumns, getWorkflowRunRowClassName } from './workflow-run-columns';

export interface WorkflowRunsTabProps {
  readonly catalogItems: readonly WorkflowCatalogItem[];
  readonly autoRefresh: boolean;
  readonly selectedWorkflowJump: { readonly workflowType: string; readonly nonce: number } | null;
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

const CATEGORY_FACET_OPTIONS: readonly FacetedFilterOption[] = CATEGORY_FILTER_OPTIONS.filter(
  (opt) => opt.value !== ALL_WORKFLOW_FILTER,
).map((opt) => ({ value: opt.value, label: opt.label }));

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
  selectedWorkflowJump,
  onNavigate,
}: WorkflowRunsTabProps): React.JSX.Element {
  const { orgUnitId, subject } = useOperatorSession();

  const [categoryFilter, setCategoryFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [statusFilter, setStatusFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [queueFilter, setQueueFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [workflowTypeFilter, setWorkflowTypeFilter] = useState<string>(ALL_WORKFLOW_FILTER);
  const [searchPrefix, setSearchPrefix] = useState<string>('');

  useEffect(() => {
    if (!selectedWorkflowJump) return;
    setCategoryFilter(ALL_WORKFLOW_FILTER);
    setWorkflowTypeFilter(selectedWorkflowJump.workflowType);
  }, [selectedWorkflowJump]);

  const debouncedPrefix = useDebouncedValue(searchPrefix.trim(), 300);
  const runScopeKey = `${orgUnitId}::${subject}::${categoryFilter}::${statusFilter}::${queueFilter}::${workflowTypeFilter}::${debouncedPrefix}`;
  const [runPagination, setRunPagination] = useState<{
    readonly scopeKey: string;
    readonly stack: readonly (string | undefined)[];
  }>({ scopeKey: runScopeKey, stack: [undefined] });
  const runTokenStack =
    runPagination.scopeKey === runScopeKey ? runPagination.stack : [undefined];

  const workflowsQuery = useWorkflows(
    {
      status: parseWorkflowStatusFilter(statusFilter),
      category: parseWorkflowCategoryFilter(categoryFilter),
      taskQueue: queueFilter === ALL_WORKFLOW_FILTER ? undefined : queueFilter,
      workflowType: workflowTypeFilter === ALL_WORKFLOW_FILTER ? undefined : workflowTypeFilter,
      workflowIdPrefix: debouncedPrefix || undefined,
      pageSize: 25,
      nextPageToken: runTokenStack[runTokenStack.length - 1],
    },
    { autoRefresh },
  );

  const runs = workflowsQuery.data?.items ?? [];
  const nextRunToken = workflowsQuery.data?.nextPageToken ?? null;

  const workflowFacetOptions = useMemo<readonly FacetedFilterOption[]>(() => {
    const activeCat = parseWorkflowCategoryFilter(categoryFilter);
    const items = activeCat
      ? catalogItems.filter((item) => item.category === activeCat)
      : catalogItems;
    return items.map((item) => ({
      value: item.workflowType,
      label: item.displayName,
      sublabel: item.taskQueue,
    }));
  }, [catalogItems, categoryFilter]);

  const hasRunFilters =
    categoryFilter !== ALL_WORKFLOW_FILTER ||
    statusFilter !== ALL_WORKFLOW_FILTER ||
    queueFilter !== ALL_WORKFLOW_FILTER ||
    workflowTypeFilter !== ALL_WORKFLOW_FILTER ||
    searchPrefix.trim().length > 0;

  const runColumns = useMemo(() => buildWorkflowRunColumns(), []);

  const handleCategoryChange = (next: Set<string>): void => {
    const nextCategory = singleSelectFromSet(next, categoryFilter);
    setCategoryFilter(nextCategory);
    if (nextCategory !== ALL_WORKFLOW_FILTER) {
      const parsedCat = parseWorkflowCategoryFilter(nextCategory);
      const matchesCurrent = catalogItems.some(
        (item) => item.workflowType === workflowTypeFilter && item.category === parsedCat,
      );
      if (!matchesCurrent) setWorkflowTypeFilter(ALL_WORKFLOW_FILTER);
    }
  };

  const clearRunFilters = (): void => {
    setCategoryFilter(ALL_WORKFLOW_FILTER);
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
              title="Category"
              options={CATEGORY_FACET_OPTIONS}
              selectedValues={
                categoryFilter === ALL_WORKFLOW_FILTER ? new Set() : new Set([categoryFilter])
              }
              onChange={handleCategoryChange}
            />
            <DataTableFacetedFilter
              title="Status"
              options={STATUS_FACET_OPTIONS}
              selectedValues={
                statusFilter === ALL_WORKFLOW_FILTER ? new Set() : new Set([statusFilter])
              }
              onChange={(next) => setStatusFilter(singleSelectFromSet(next, statusFilter))}
            />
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
        emptyDescription="Execution runs will appear here as connections sync or operational workflows trigger."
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

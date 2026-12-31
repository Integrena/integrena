import {
  DataTable,
  DataTableFacetedFilter,
  type FacetedFilterOption,
} from '@integrena/ui';
import { Workflow } from 'lucide-react';
import React, { useMemo } from 'react';
import type { CockpitNavigateFn } from '../../shared';
import {
  buildWorkflowRunColumns,
  getWorkflowRunRowClassName,
  type WorkflowRunRow,
} from './workflow-run-columns';

export interface WorkflowRunsTableProps {
  readonly rows: readonly WorkflowRunRow[];
  readonly isLoading?: boolean;
  readonly ariaLabel?: string;
  readonly enableRowSelection?: boolean;
  readonly showTagsAndQueue?: boolean;
  readonly showRecords?: boolean;
  readonly pageSize?: number;
  readonly searchValue?: string;
  readonly onSearchChange?: (value: string) => void;
  readonly searchPlaceholder?: string;
  readonly statusOptions?: readonly FacetedFilterOption[];
  readonly selectedStatus?: string | null;
  readonly onStatusChange?: (next: Set<string>) => void;
  readonly extraFilters?: React.ReactNode;
  readonly hasActiveFilters?: boolean;
  readonly onClearFilters?: () => void;
  readonly emptyTitle?: string;
  readonly emptyDescription?: string;
  readonly noMatchesTitle?: string;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowRunsTable({
  rows,
  isLoading = false,
  ariaLabel = 'Workflow execution runs',
  enableRowSelection = false,
  showTagsAndQueue = true,
  showRecords = true,
  pageSize,
  searchValue,
  onSearchChange,
  searchPlaceholder = 'Search workflow, item, run...',
  statusOptions,
  selectedStatus,
  onStatusChange,
  extraFilters,
  hasActiveFilters = false,
  onClearFilters,
  emptyTitle = 'No workflow runs',
  emptyDescription = 'Execution runs will appear here as workflows trigger.',
  noMatchesTitle = 'No workflow runs matched.',
  onNavigate,
}: WorkflowRunsTableProps): React.JSX.Element {
  const columns = useMemo(
    () => buildWorkflowRunColumns({ showTagsAndQueue, showRecords }),
    [showRecords, showTagsAndQueue],
  );

  const hasFilterSlot = Boolean((statusOptions && onStatusChange) || extraFilters);

  return (
    <DataTable
      variant="grid"
      density="comfortable"
      enableRowSelection={enableRowSelection}
      columns={columns}
      data={rows}
      pagination={pageSize ? { pageIndex: 0, pageSize } : undefined}
      getRowId={(row) => row.rowId}
      getRowClassName={getWorkflowRunRowClassName}
      isLoading={isLoading}
      ariaLabel={ariaLabel}
      searchValue={searchValue}
      onSearchChange={onSearchChange}
      searchPlaceholder={searchPlaceholder}
      searchAriaLabel={`Search ${ariaLabel.toLowerCase()}`}
      hasActiveFilters={hasActiveFilters}
      onClearFilters={onClearFilters}
      onRowClick={(row) => {
        if (row.workflowId) {
          onNavigate({ to: '/workflows/$workflowId', workflowId: row.workflowId });
        }
      }}
      filterSlot={
        hasFilterSlot ? (
          <div className="flex flex-wrap items-center gap-2">
            {statusOptions && onStatusChange ? (
              <DataTableFacetedFilter
                title="Status"
                options={statusOptions}
                selectedValues={selectedStatus ? new Set([selectedStatus]) : new Set()}
                onChange={onStatusChange}
              />
            ) : null}
            {extraFilters}
          </div>
        ) : undefined
      }
      emptyIcon={<Workflow aria-hidden="true" className="h-6 w-6" />}
      emptyTitle={emptyTitle}
      emptyDescription={emptyDescription}
      noMatchesTitle={noMatchesTitle}
    />
  );
}

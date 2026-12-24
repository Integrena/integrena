import { Button, DataTable } from '@integrena/ui';
import type { OnChangeFn, PaginationState } from '@tanstack/react-table';
import { Database, X } from 'lucide-react';
import React, { useMemo } from 'react';
import { type DataEntityColumn, DataEntityStorageTier } from '../../domain';
import { buildEntityRecordColumns } from './entity-records-columns';
import type { CockpitNavigateFn } from './navigation';

export interface EntityRecordsGridProps {
  readonly entityKey: string;
  readonly entityLabel: string;
  readonly primaryKey: string;
  readonly storageTier?: string;
  readonly columns: readonly DataEntityColumn[];
  readonly piiMasked?: boolean;
  readonly rows: readonly Readonly<Record<string, unknown>>[];
  readonly totalCount: number;
  readonly isLoading: boolean;
  readonly pagination: PaginationState;
  readonly onPaginationChange: OnChangeFn<PaginationState>;
  readonly searchValue: string;
  readonly onSearchChange: (value: string) => void;
  readonly batchIdFilter?: string;
  readonly onClearBatchFilter?: () => void;
  readonly filterResetKey: string;
  readonly ariaLabel: string;
  readonly onNavigate: CockpitNavigateFn;
  readonly onRecordSelect?: (recordId: string, row: Readonly<Record<string, unknown>>) => void;
}

export function EntityRecordsGrid({
  entityKey,
  entityLabel,
  primaryKey,
  storageTier = DataEntityStorageTier.POSTGRES,
  columns,
  piiMasked = false,
  rows,
  totalCount,
  isLoading,
  pagination,
  onPaginationChange,
  searchValue,
  onSearchChange,
  batchIdFilter,
  onClearBatchFilter,
  filterResetKey,
  ariaLabel,
  onNavigate,
  onRecordSelect,
}: EntityRecordsGridProps): React.JSX.Element {
  const tableColumns = useMemo(
    () => buildEntityRecordColumns(columns, piiMasked),
    [columns, piiMasked],
  );

  const isLakehouseParquet = storageTier === DataEntityStorageTier.LAKEHOUSE_PARQUET;
  const hasBatchChip = Boolean(batchIdFilter && batchIdFilter.trim().length > 0);

  return (
    <DataTable
      variant="grid"
      density="compact"
      maxHeight="560px"
      columns={tableColumns}
      data={rows}
      getRowId={(row) => {
        const idVal = row['id'] ?? row[primaryKey];
        if (typeof idVal === 'string' && idVal.trim().length > 0) {
          return idVal;
        }
        if (typeof idVal === 'number' && Number.isFinite(idVal)) {
          return String(idVal);
        }
        return JSON.stringify(row);
      }}
      ariaLabel={ariaLabel}
      manualPagination
      pagination={pagination}
      onPaginationChange={onPaginationChange}
      totalRowCount={totalCount}
      filterResetKey={filterResetKey}
      searchValue={searchValue}
      onSearchChange={onSearchChange}
      searchPlaceholder={`Search ${entityLabel.toLowerCase()}...`}
      searchAriaLabel={`Search ${entityLabel.toLowerCase()}`}
      hasActiveFilters={searchValue.trim().length > 0 || hasBatchChip}
      onClearFilters={() => {
        onSearchChange('');
        onClearBatchFilter?.();
      }}
      filterSlot={
        hasBatchChip ? (
          <div className="inline-flex items-center gap-1.5 rounded-md border border-border bg-muted/60 px-2.5 py-1 text-xs">
            <span className="text-muted-foreground">Batch:</span>
            <span className="font-mono font-medium text-foreground">{batchIdFilter}</span>
            {onClearBatchFilter ? (
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                aria-label="Clear batch filter"
                onClick={onClearBatchFilter}
                className="h-4 w-4 text-muted-foreground hover:text-foreground"
              >
                <X aria-hidden="true" className="h-3 w-3" />
              </Button>
            ) : null}
          </div>
        ) : undefined
      }
      onRowClick={(row) => {
        if (isLakehouseParquet) {
          const lookupKey = row[primaryKey] ?? row['id'];
          if (typeof lookupKey === 'string' && lookupKey.trim().length > 0) {
            onNavigate({ to: '/lineage', q: lookupKey.trim() });
          }
          return;
        }
        const rawId = row['id'] ?? row[primaryKey];
        const recordId = typeof rawId === 'string' ? rawId : String(rawId ?? '');
        if (recordId) {
          if (onRecordSelect) {
            onRecordSelect(recordId, row);
          } else {
            onNavigate({
              to: '/explorer/$entityKey/$recordId',
              entityKey,
              recordId,
            });
          }
        }
      }}
      emptyIcon={<Database aria-hidden="true" className="h-6 w-6" />}
      emptyTitle={`No ${entityLabel.toLowerCase()} synced yet`}
      noMatchesTitle="No matching records found"
      isLoading={isLoading}
    />
  );
}

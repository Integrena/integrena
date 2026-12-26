import { Button, DataTable } from '@integrena/ui';
import type { OnChangeFn, PaginationState } from '@tanstack/react-table';
import { Database, X } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { type DataEntityColumn, DataEntityStorageTier } from '../../domain';
import { EntityColumnsPopover } from './EntityColumnsPopover';
import { EntityRecordInlinePreview } from './EntityRecordInlinePreview';
import {
  buildEntityRecordColumns,
  resolveDefaultVisibleColumnKeys,
} from './entity-records-columns';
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

function getEntityRowClassName(row: Readonly<Record<string, unknown>>): string | undefined {
  const raw = row['status'] ?? row['lifecycle_status'] ?? row['severity'];
  if (typeof raw !== 'string') return undefined;
  const upper = raw.toUpperCase();
  if (
    upper.includes('FAIL') ||
    upper.includes('ERROR') ||
    upper.includes('FAULT') ||
    upper.includes('CRITICAL') ||
    upper.includes('ESCALATED')
  ) {
    return 'bg-status-critical-bg/55 hover:bg-status-critical-bg/85';
  }
  if (upper.includes('QUARANTIN') || upper.includes('PARTIAL') || upper.includes('DEGRADED')) {
    return 'bg-status-warning-bg/55 hover:bg-status-warning-bg/85';
  }
  return undefined;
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
  const defaultVisibleKeys = useMemo(
    () => new Set(resolveDefaultVisibleColumnKeys(columns)),
    [columns],
  );
  const [customVisibility, setCustomVisibility] = useState<{
    readonly scope: string;
    readonly keys: ReadonlySet<string>;
  } | null>(null);

  const columnScope = `${entityKey}:${columns.map((c) => c.key).join(',')}`;
  const visibleColumnKeys =
    customVisibility && customVisibility.scope === columnScope
      ? customVisibility.keys
      : defaultVisibleKeys;

  const handleToggleColumn = (key: string): void => {
    const next = new Set(visibleColumnKeys);
    if (next.has(key)) {
      if (next.size <= 1) return;
      next.delete(key);
    } else {
      next.add(key);
    }
    setCustomVisibility({ scope: columnScope, keys: next });
  };

  const tableColumns = useMemo(
    () =>
      buildEntityRecordColumns(columns, piiMasked, {
        visibleColumnKeys,
        enableRowExpand: true,
      }),
    [columns, piiMasked, visibleColumnKeys],
  );

  const isLakehouseParquet = storageTier === DataEntityStorageTier.LAKEHOUSE_PARQUET;
  const hasBatchChip = Boolean(batchIdFilter && batchIdFilter.trim().length > 0);

  const openRecord = (row: Readonly<Record<string, unknown>>): void => {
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
  };

  return (
    <DataTable
      variant="grid"
      density="comfortable"
      enableRowSelection
      maxHeight="max(24rem, calc(100dvh - 23rem))"
      columns={tableColumns}
      data={rows}
      getRowClassName={getEntityRowClassName}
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
          <div className="inline-flex items-center gap-1.5 rounded-lg border border-border bg-card px-2.5 py-1 text-xs shadow-2xs">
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
      toolbarRight={
        <EntityColumnsPopover
          columns={columns}
          visibleKeys={visibleColumnKeys}
          onToggleColumn={handleToggleColumn}
          onResetDefaults={() => setCustomVisibility(null)}
        />
      }
      renderExpandedRow={(row) => (
        <EntityRecordInlinePreview
          columns={columns}
          row={row.original}
          actionLabel={isLakehouseParquet ? 'Open Lineage' : 'Inspect Full Record'}
          onOpenDetail={() => openRecord(row.original)}
        />
      )}
      onRowClick={openRecord}
      emptyIcon={<Database aria-hidden="true" className="h-6 w-6" />}
      emptyTitle={`No ${entityLabel.toLowerCase()} synced yet`}
      noMatchesTitle="No matching records found"
      isLoading={isLoading}
    />
  );
}

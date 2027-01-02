import {
  Badge,
  Button,
  PageHeader,
  SearchableSelect,
  type SearchableSelectOption,
} from '@integrena/ui';
import type { PaginationState } from '@tanstack/react-table';
import { Lock, RefreshCw } from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import {
  useDataEntities,
  useDataEntityRecords,
  useDebouncedValue,
  useOperatorSession,
  useOrphanQualityReport,
} from '../../application';
import { canViewUnmaskedPii, DataEntityStorageTier } from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  EntityRecordsGrid,
  formatInteger,
} from '../shared';
import { OrphanQualityAlert } from './data-explorer/OrphanQualityAlert';

export interface DataExplorerPageProps {
  readonly initialEntityKey?: string;
  readonly initialQuery?: string;
  readonly initialBatchId?: string;
  readonly onNavigate: CockpitNavigateFn;
}

const DEFAULT_PAGE_SIZE = 50;

export function DataExplorerPage({
  initialEntityKey = '',
  initialQuery = '',
  initialBatchId = '',
  onNavigate,
}: DataExplorerPageProps): React.JSX.Element {
  const { orgUnitId, capabilities } = useOperatorSession();
  const hasPiiViewer = canViewUnmaskedPii(capabilities);

  const [entityKey, setEntityKey] = useState<string>(initialEntityKey);
  const [searchInput, setSearchInput] = useState<string>(initialQuery);
  const [batchIdFilter, setBatchIdFilter] = useState<string>(initialBatchId);
  const [pagination, setPagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize: DEFAULT_PAGE_SIZE,
  });

  useEffect(() => {
    setEntityKey(initialEntityKey);
    setSearchInput(initialQuery);
    setBatchIdFilter(initialBatchId);
    setPagination((prev) => (prev.pageIndex === 0 ? prev : { ...prev, pageIndex: 0 }));
  }, [initialEntityKey, initialQuery, initialBatchId]);

  const entitiesQuery = useDataEntities();
  const orphanQuery = useOrphanQualityReport();

  const catalog = entitiesQuery.data ?? [];
  const activeSpec = useMemo(() => {
    const exact = catalog.find((item) => item.entityKey === entityKey);
    return exact ?? catalog[0] ?? null;
  }, [catalog, entityKey]);

  const effectiveEntityKey = activeSpec?.entityKey ?? entityKey;
  const activeStorageTier = activeSpec?.storageTier ?? DataEntityStorageTier.POSTGRES;
  const supportsBatchFilter = activeStorageTier === DataEntityStorageTier.LAKEHOUSE_PARQUET;
  const debouncedQuery = useDebouncedValue(searchInput.trim(), 250);

  const recordsQuery = useDataEntityRecords({
    entityKey: effectiveEntityKey,
    query: debouncedQuery || undefined,
    batchId:
      supportsBatchFilter && batchIdFilter.trim().length > 0 ? batchIdFilter.trim() : undefined,
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
  });

  const rows = recordsQuery.data?.rows ?? [];
  const columns = recordsQuery.data?.columns ?? activeSpec?.columns ?? [];
  const totalCount = recordsQuery.data?.totalCount ?? activeSpec?.totalCount ?? 0;
  const activeEntityLabel = recordsQuery.data?.label ?? activeSpec?.label ?? 'Records';
  const activePrimaryKey = activeSpec?.primaryKey ?? 'id';
  const isPiiMasked = Boolean(recordsQuery.data?.piiMasked);

  const selectOptions = useMemo<readonly SearchableSelectOption[]>(
    () =>
      catalog.map((item) => ({
        value: item.entityKey,
        label: (
          <span className="flex w-full items-center justify-between gap-3 py-0.5">
            <span className="flex min-w-0 items-center gap-2">
              <span className="truncate font-medium text-foreground">{item.label}</span>
              {item.piiProtected && !hasPiiViewer ? (
                <Lock
                  role="img"
                  aria-label="Protected entity"
                  className="h-3 w-3 shrink-0 text-status-warning-fg"
                />
              ) : null}
            </span>
            <span className="rounded-full bg-muted px-1.5 py-0.5 font-mono text-xs tabular-nums text-muted-foreground">
              {formatInteger(
                item.entityKey === effectiveEntityKey && recordsQuery.data
                  ? recordsQuery.data.totalCount
                  : item.totalCount,
              )}
            </span>
          </span>
        ),
        searchString: `${item.label} ${item.entityKey} ${item.canonicalEntityType}`,
      })),
    [catalog, effectiveEntityKey, hasPiiViewer, recordsQuery.data],
  );

  return (
    <div className="space-y-6">
      <PageHeader
        title="Data Explorer"
        description="Browse synced entities, preview fields inline, or inspect full record lineage."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={entitiesQuery.isFetching || recordsQuery.isFetching || orphanQuery.isFetching}
            onClick={() => {
              void entitiesQuery.refetch();
              void recordsQuery.refetch();
              void orphanQuery.refetch();
            }}
            className="gap-1.5"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${
                entitiesQuery.isFetching || recordsQuery.isFetching ? 'animate-spin' : ''
              }`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={entitiesQuery.problem ?? recordsQuery.problem}
        onRetry={() => {
          void entitiesQuery.refetch();
          void recordsQuery.refetch();
        }}
      />

      <OrphanQualityAlert
        report={orphanQuery.data}
        onSelectEntity={(nextKey) => {
          setEntityKey(nextKey);
          setPagination((prev) => ({ ...prev, pageIndex: 0 }));
        }}
      />

      <div className="flex flex-col justify-between gap-4 border-b border-border pb-4 sm:flex-row sm:items-center">
        <div className="w-full sm:max-w-sm">
          <SearchableSelect
            ariaLabel="Select data entity"
            options={selectOptions}
            value={effectiveEntityKey}
            onChange={(next) => {
              setEntityKey(next);
              const nextSpec = catalog.find((item) => item.entityKey === next);
              if (nextSpec?.storageTier !== DataEntityStorageTier.LAKEHOUSE_PARQUET) {
                setBatchIdFilter('');
              }
              setPagination((prev) => ({ ...prev, pageIndex: 0 }));
            }}
            placeholder="Select an entity..."
            searchPlaceholder="Search entities..."
            emptyText="No entities found."
          />
        </div>

        <div className="flex flex-wrap items-center gap-3">
          {isPiiMasked ? (
            <Badge
              variant="outline"
              className="gap-1 border-status-warning-border bg-status-warning-bg text-xs font-medium text-status-warning-fg"
            >
              <Lock aria-hidden="true" className="h-3 w-3" />
              <span>Sensitive fields masked</span>
            </Badge>
          ) : null}
          <span className="font-mono text-xs text-muted-foreground">
            Viewing <span className="font-semibold text-foreground">{activeEntityLabel}</span> ·{' '}
            <span className="font-semibold text-foreground">{formatInteger(totalCount)}</span>{' '}
            {totalCount === 1 ? 'record' : 'records'}
          </span>
        </div>
      </div>

      <EntityRecordsGrid
        entityKey={effectiveEntityKey}
        entityLabel={activeEntityLabel}
        primaryKey={activePrimaryKey}
        storageTier={activeStorageTier}
        columns={columns}
        piiMasked={isPiiMasked}
        rows={rows}
        totalCount={totalCount}
        isLoading={entitiesQuery.isLoading || recordsQuery.isLoading}
        pagination={pagination}
        onPaginationChange={setPagination}
        searchValue={searchInput}
        onSearchChange={setSearchInput}
        batchIdFilter={supportsBatchFilter ? batchIdFilter : undefined}
        onClearBatchFilter={
          supportsBatchFilter && batchIdFilter ? () => setBatchIdFilter('') : undefined
        }
        filterResetKey={`${orgUnitId}|${effectiveEntityKey}|${debouncedQuery}|${batchIdFilter}`}
        ariaLabel="Data Explorer records table"
        onNavigate={onNavigate}
      />
    </div>
  );
}

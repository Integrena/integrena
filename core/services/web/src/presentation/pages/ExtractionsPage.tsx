import {
  Button,
  CopyableIdPill,
  DataTable,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  Input,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { ChevronRight, Layers, RefreshCw } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useDebouncedValue, useExtractions, useOperatorSession } from '../../application';
import { type ExtractionJob, ExtractionJobStatus } from '../../domain';
import {
  ApiProblemBanner,
  formatInteger,
  getCategoryBadgeClass,
  mapOpsStatusTone,
} from '../shared';

export interface ExtractionsPageProps {
  readonly onOpenJob: (jobId: string) => void;
}

const ALL_STATUS = '__ALL__';

export function ExtractionsPage({ onOpenJob }: ExtractionsPageProps): React.JSX.Element {
  const { orgUnitId } = useOperatorSession();
  const [statusFilter, setStatusFilter] = useState<string>(ALL_STATUS);
  const [requestedBySearch, setRequestedBySearch] = useState<string>('');
  const [hesVendorFilter, setHesVendorFilter] = useState<string>('');
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 20 });

  const debouncedRequestedBy = useDebouncedValue(requestedBySearch.trim(), 300);
  const debouncedHesVendor = useDebouncedValue(hesVendorFilter.trim(), 300);

  const extractionsQuery = useExtractions({
    status:
      statusFilter === ALL_STATUS
        ? undefined
        : Object.values(ExtractionJobStatus).find((s) => s === statusFilter),
    requestedBySystem: debouncedRequestedBy || undefined,
    hesVendor: debouncedHesVendor || undefined,
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
  });

  const columns = useMemo<readonly ColumnDef<ExtractionJob, unknown>[]>(
    () => [
      {
        accessorKey: 'id',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Job ID" />,
        cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={20} />,
      },
      {
        accessorKey: 'requestedBySystem',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Requested By" />,
        cell: ({ row }) => (
          <span className="text-sm font-semibold text-brand-ink">
            {row.original.requestedBySystem}
          </span>
        ),
      },
      {
        accessorKey: 'deliveryMode',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Mode" />,
        cell: ({ row }) => (
          <span
            className={`inline-flex items-center whitespace-nowrap rounded-md border px-2 py-0.5 text-xs font-medium ${getCategoryBadgeClass(row.original.deliveryMode)}`}
          >
            {row.original.deliveryMode}
          </span>
        ),
      },
      {
        accessorKey: 'status',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Status" />,
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ),
      },
      {
        id: 'slices',
        header: ({ column }) => (
          <DataTableColumnHeader column={column} title="Slices" align="right" />
        ),
        meta: { headerClassName: 'text-right', cellClassName: 'text-right' },
        cell: ({ row }) => (
          <span className="whitespace-nowrap text-sm tabular-nums text-foreground">
            {formatInteger(row.original.completedSlices)} /{' '}
            <span
              className={
                row.original.failedSlices > 0
                  ? 'font-semibold text-status-critical-fg'
                  : 'text-muted-foreground'
              }
            >
              {formatInteger(row.original.failedSlices)}
            </span>{' '}
            / <span className="text-muted-foreground">{formatInteger(row.original.totalSlices)}</span>
          </span>
        ),
      },
      {
        accessorKey: 'correlationId',
        header: 'Correlation ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.correlationId} truncateLength={20} />,
      },
      {
        accessorKey: 'createdAtUtc',
        size: 140,
        header: ({ column }) => (
          <DataTableColumnHeader column={column} title="Created" align="right" />
        ),
        meta: { headerClassName: 'w-36 text-right', cellClassName: 'w-36 text-right' },
        cell: ({ row }) => (
          <span
            title={`${formatLocalTimestamp(row.original.createdAtUtc)} (${formatUtcTimestamp(row.original.createdAtUtc)})`}
            className="whitespace-nowrap text-sm tabular-nums text-muted-foreground"
          >
            {formatRelativeTime(row.original.createdAtUtc)}
          </span>
        ),
      },
      {
        id: 'actions',
        size: 40,
        header: () => <span className="sr-only">Inspect</span>,
        enableSorting: false,
        meta: { stopRowClick: true, headerClassName: 'w-10', cellClassName: 'w-10 text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            aria-label="Inspect"
            onClick={() => onOpenJob(row.original.id)}
            className="text-muted-foreground/60 hover:text-foreground"
          >
            <ChevronRight aria-hidden="true" className="h-4 w-4" />
          </Button>
        ),
      },
    ],
    [onOpenJob],
  );

  const items = extractionsQuery.data?.items ?? [];
  const totalCount = extractionsQuery.data?.totalCount ?? 0;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Extractions"
        description="Monitor bulk extraction jobs, slice execution progress, and delivery modes."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={extractionsQuery.isFetching}
            onClick={() => void extractionsQuery.refetch()}
            className="h-8 gap-1.5 text-xs"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${extractionsQuery.isFetching ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={extractionsQuery.problem}
        onRetry={() => void extractionsQuery.refetch()}
        titlePrefix="Extraction Jobs Query Failed"
      />

      <DataTable
        variant="grid"
        density="comfortable"
        enableRowSelection
        ariaLabel="HES extraction jobs"
        data={items}
        columns={columns}
        getRowId={(row) => row.id}
        isLoading={extractionsQuery.isLoading}
        manualPagination
        pagination={pagination}
        onPaginationChange={setPagination}
        totalRowCount={totalCount}
        filterResetKey={`${orgUnitId}|${statusFilter}|${debouncedRequestedBy}|${debouncedHesVendor}`}
        onRowClick={(row) => onOpenJob(row.id)}
        searchValue={requestedBySearch}
        onSearchChange={setRequestedBySearch}
        searchPlaceholder="Filter by requesting system (e.g. oracle_mdm)..."
        searchAriaLabel="Filter by requesting system"
        hasActiveFilters={
          statusFilter !== ALL_STATUS ||
          requestedBySearch.trim().length > 0 ||
          hesVendorFilter.trim().length > 0
        }
        onClearFilters={() => {
          setStatusFilter(ALL_STATUS);
          setRequestedBySearch('');
          setHesVendorFilter('');
        }}
        filterSlot={
          <div className="flex flex-wrap items-center gap-2">
            <Select value={statusFilter} onValueChange={setStatusFilter}>
              <SelectTrigger aria-label="Filter extraction status" className="h-8 w-44 text-xs">
                <SelectValue placeholder="All Statuses" />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ALL_STATUS}>All Statuses</SelectItem>
                {Object.values(ExtractionJobStatus).map((status) => (
                  <SelectItem key={status} value={status}>
                    {status}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            <Input
              aria-label="Filter by HES vendor"
              className="h-8 w-40 text-xs"
              placeholder="HES vendor..."
              value={hesVendorFilter}
              onChange={(event) => setHesVendorFilter(event.target.value)}
            />
          </div>
        }
        emptyIcon={<Layers aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No extraction jobs recorded"
      />
    </div>
  );
}

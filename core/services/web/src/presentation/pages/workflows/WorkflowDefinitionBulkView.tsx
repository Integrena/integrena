import {
  Button,
  CopyableIdPill,
  DataTable,
  DataTableColumnHeader,
  formatRelativeTime,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { ArrowUpRight, FileCode2, Layers, Package, RotateCcw } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useBatches, useExtractions } from '../../../application';
import {
  type BatchManifest,
  type ExtractionJob,
  ReplayStage,
  ReplayTargetType,
  WorkflowBulkViewKind,
  type WorkflowBulkViewKindValue,
} from '../../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatInteger,
  mapOpsStatusTone,
  RawSnippetSheet,
  type RawSnippetTarget,
  type ReplaySeed,
  ReplaySheet,
} from '../../shared';

export interface WorkflowDefinitionBulkViewProps {
  readonly bulkView: WorkflowBulkViewKindValue;
  readonly canOperate: boolean;
  readonly onNavigate: CockpitNavigateFn;
}

const DEFAULT_BULK_LIMIT = 25;

export function WorkflowDefinitionBulkView({
  bulkView,
  canOperate,
  onNavigate,
}: WorkflowDefinitionBulkViewProps): React.JSX.Element {
  const [snippetTarget, setSnippetTarget] = useState<RawSnippetTarget | null>(null);
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  const isExtractions = bulkView === WorkflowBulkViewKind.BULK_EXTRACTIONS;
  const batchesQuery = useBatches(
    { limit: DEFAULT_BULK_LIMIT, offset: 0 },
    { enabled: !isExtractions },
  );
  const extractionsQuery = useExtractions(
    { limit: DEFAULT_BULK_LIMIT, offset: 0 },
    { enabled: isExtractions },
  );

  const batchColumns = useMemo<ColumnDef<BatchManifest>[]>(
    () => [
      {
        accessorKey: 'id',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Batch ID" />,
        cell: ({ row }) => <CopyableIdPill value={row.original.id} />,
      },
      {
        accessorKey: 'status',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Status" />,
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ),
      },
      {
        id: 'counts',
        header: 'Valid / Quarantined',
        cell: ({ row }) => (
          <span className="text-sm tabular-nums text-foreground">
            {formatInteger(row.original.validRowCount)} /{' '}
            {formatInteger(row.original.quarantinedRowCount)}
          </span>
        ),
      },
      {
        accessorKey: 'receivedAtUtc',
        header: 'Received',
        cell: ({ row }) => (
          <span className="text-xs text-muted-foreground">
            {formatRelativeTime(row.original.receivedAtUtc)}
          </span>
        ),
      },
      {
        id: 'actions',
        header: () => <span className="sr-only">Actions</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <div className="inline-flex items-center gap-1">
            {row.original.bronzeUri ? (
              <Button
                type="button"
                variant="ghost"
                size="xs"
                className="gap-1"
                onClick={() =>
                  setSnippetTarget({
                    batchId: row.original.id,
                    totalBytes: row.original.bronzeBytes,
                    label: `Bronze Raw · ${row.original.id}`,
                  })
                }
              >
                <FileCode2 aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Raw</span>
              </Button>
            ) : null}
            {canOperate ? (
              <Button
                type="button"
                variant="ghost"
                size="xs"
                className="gap-1"
                onClick={() =>
                  setReplaySeed({
                    targetId: row.original.id,
                    targetType: ReplayTargetType.BATCH,
                    targetStage: ReplayStage.STAGE_1_BRONZE_RAW,
                    correlationId: row.original.correlationId,
                  })
                }
              >
                <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Replay</span>
              </Button>
            ) : null}
          </div>
        ),
      },
    ],
    [canOperate],
  );

  const extractionColumns = useMemo<ColumnDef<ExtractionJob>[]>(
    () => [
      {
        accessorKey: 'id',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Extraction Job" />,
        cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={20} />,
      },
      {
        accessorKey: 'requestedBySystem',
        header: 'Requested By',
        cell: ({ row }) => (
          <span className="text-sm font-medium">{row.original.requestedBySystem}</span>
        ),
      },
      {
        accessorKey: 'status',
        header: 'Status',
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ),
      },
      {
        id: 'slices',
        header: 'Slices',
        cell: ({ row }) => (
          <span className="text-sm tabular-nums">
            {formatInteger(row.original.completedSlices)} / {formatInteger(row.original.totalSlices)}
          </span>
        ),
      },
    ],
    [],
  );

  return (
    <div className="space-y-3">
      {isExtractions ? (
        <>
          <ApiProblemBanner
            problem={extractionsQuery.problem}
            onRetry={() => void extractionsQuery.refetch()}
          />
          <div className="flex justify-end">
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="gap-1.5 text-xs"
              onClick={() => onNavigate({ to: '/extractions' })}
            >
              <span>Open Full Extractions View</span>
              <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          </div>
          <DataTable
            variant="grid"
            density="comfortable"
            columns={extractionColumns}
            data={extractionsQuery.data?.items ?? []}
            getRowId={(job) => job.id}
            isLoading={extractionsQuery.isLoading}
            ariaLabel="Bulk extraction jobs"
            onRowClick={(job) => onNavigate({ to: '/extractions/$jobId', jobId: job.id })}
            emptyIcon={<Layers aria-hidden="true" className="h-6 w-6" />}
            emptyTitle="No extraction jobs yet"
          />
        </>
      ) : (
        <>
          <ApiProblemBanner
            problem={batchesQuery.problem}
            onRetry={() => void batchesQuery.refetch()}
          />
          <div className="flex justify-end">
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="gap-1.5 text-xs"
              onClick={() => onNavigate({ to: '/batches' })}
            >
              <span>Open Full Batches View</span>
              <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          </div>
          <DataTable
            variant="grid"
            density="comfortable"
            columns={batchColumns}
            data={batchesQuery.data?.items ?? []}
            getRowId={(b) => b.id}
            isLoading={batchesQuery.isLoading}
            ariaLabel="Workflow ingest batches"
            emptyIcon={<Package aria-hidden="true" className="h-6 w-6" />}
            emptyTitle="No ingest batches yet"
          />
        </>
      )}
      <RawSnippetSheet target={snippetTarget} onClose={() => setSnippetTarget(null)} />
      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}

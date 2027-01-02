import { Button, CopyableIdPill, DataTable, FormSection, StatusBadge } from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Activity, ArrowUpRight, Package } from 'lucide-react';
import React, { useMemo } from 'react';
import { useDataEntities } from '../../../application';
import type {
  LineageBatchSummary,
  LineageTraceItem,
  WorkflowExecutionDetail,
} from '../../../domain';
import { findLakehouseEntityKey } from '../entity-catalog-lookup';
import type { CockpitNavigateFn } from '../navigation';
import { formatInteger, formatLayerLabel, mapOpsStatusTone } from '../status-mapping';
import { formatDurationCompact } from './PipelineSharedBlocks';
import { TechnicalDetailsDisclosure } from './TechnicalDetailsDisclosure';
import { WorkflowExecutionTimelineSection } from './WorkflowExecutionTimelineSection';
import { WorkflowStageOverviewCard } from './WorkflowStageOverviewCard';

export interface WorkflowStageViewProps {
  readonly workflowId?: string | null;
  readonly workflowDetail?: WorkflowExecutionDetail | null;
  readonly isLoadingWorkflow?: boolean;
  readonly batches?: readonly LineageBatchSummary[];
  readonly traces?: readonly LineageTraceItem[];
  readonly showOpenBatchButton?: boolean;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowStageView({
  workflowId,
  workflowDetail,
  isLoadingWorkflow = false,
  batches = [],
  traces = [],
  showOpenBatchButton = false,
  onNavigate,
}: WorkflowStageViewProps): React.JSX.Element {
  const effectiveWorkflowId = workflowDetail?.summary.workflowId ?? workflowId ?? null;
  const pipelineSummary = workflowDetail?.pipelineSummary ?? null;
  const entitiesQuery = useDataEntities();
  const lakehouseEntityKey = findLakehouseEntityKey(entitiesQuery.data);

  const batchColumns = useMemo<ColumnDef<LineageBatchSummary>[]>(
    () => [
      {
        accessorKey: 'id',
        header: 'Batch ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.id} />,
      },
      {
        accessorKey: 'hesVendor',
        header: 'Source',
        cell: ({ row }) => <span className="font-mono text-xs">{row.original.hesVendor}</span>,
      },
      {
        accessorKey: 'status',
        header: 'Status',
        cell: ({ row }) => (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ),
      },
      {
        id: 'counts',
        header: 'Rows',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums text-muted-foreground">
            {formatInteger(row.original.validRowCount)}/{formatInteger(row.original.rawRowCount)}{' '}
            valid
          </span>
        ),
      },
      {
        id: 'openBatch',
        header: () => <span className="sr-only">Open</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="gap-1"
            onClick={() =>
              onNavigate({
                to: '/explorer',
                ...(lakehouseEntityKey ? { entityKey: lakehouseEntityKey } : {}),
                batchId: row.original.id,
              })
            }
          >
            <span>Inspect Readings</span>
            <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
          </Button>
        ),
      },
    ],
    [lakehouseEntityKey, onNavigate],
  );

  const traceColumns = useMemo<ColumnDef<LineageTraceItem>[]>(
    () => [
      {
        accessorKey: 'traceId',
        header: 'Trace ID',
        cell: ({ row }) => <CopyableIdPill value={row.original.traceId} />,
      },
      {
        accessorKey: 'primaryLayer',
        header: 'Stage',
        cell: ({ row }) => (
          <span className="text-xs font-medium text-foreground">
            {formatLayerLabel(row.original.primaryLayer)}
          </span>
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
        accessorKey: 'replayCount',
        header: 'Replays',
        meta: { cellClassName: 'font-mono text-xs tabular-nums' },
        cell: ({ row }) => row.original.replayCount,
      },
      {
        id: 'openLineage',
        header: () => <span className="sr-only">Open Lineage</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="gap-1"
            onClick={() => onNavigate({ to: '/lineage', q: row.original.traceId })}
          >
            <span>Open Lineage</span>
            <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
          </Button>
        ),
      },
    ],
    [onNavigate],
  );

  const stepCount = workflowDetail?.steps.length ?? 0;
  const durationMs = workflowDetail?.summary.executionDurationMs;
  const techMetaParts = [
    stepCount > 0 ? `${formatInteger(stepCount)} activity step${stepCount === 1 ? '' : 's'}` : null,
    traces.length > 0 ? `${formatInteger(traces.length)} trace${traces.length === 1 ? '' : 's'}` : null,
  ].filter(Boolean);

  return (
    <div className="space-y-4">
      {batches.length > 0 ? (
        <FormSection title={`Linked AMI Batches (${batches.length})`}>
          <DataTable
            variant="grid"
            maxHeight="none"
            columns={batchColumns}
            data={batches}
            getRowId={(b) => b.id}
            ariaLabel="Record linked batches"
            emptyIcon={<Package aria-hidden="true" className="h-5 w-5" />}
            emptyTitle="No linked batches"
          />
        </FormSection>
      ) : null}

      <TechnicalDetailsDisclosure
        label="Technical Details"
        summary={techMetaParts.length > 0 ? techMetaParts.join(' · ') : undefined}
      >
        <div className="space-y-6">
          {pipelineSummary ? (
            <FormSection title="Execution Metrics">
              <dl className="grid grid-cols-2 gap-4 sm:grid-cols-5">
                {[
                  { label: 'Fetched', value: formatInteger(pipelineSummary.recordsFetched) },
                  { label: 'Processed', value: formatInteger(pipelineSummary.recordsProcessed) },
                  { label: 'Quarantined', value: formatInteger(pipelineSummary.recordsQuarantined) },
                  { label: 'Delivered', value: formatInteger(pipelineSummary.recordsDelivered) },
                  ...(durationMs !== null && durationMs !== undefined
                    ? [{ label: 'Duration', value: formatDurationCompact(durationMs) }]
                    : []),
                ].map((metric) => (
                  <div key={metric.label}>
                    <dt className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">
                      {metric.label}
                    </dt>
                    <dd className="mt-0.5 font-mono text-sm font-semibold tabular-nums text-foreground">
                      {metric.value}
                    </dd>
                  </div>
                ))}
              </dl>
            </FormSection>
          ) : null}

          <WorkflowStageOverviewCard
            effectiveWorkflowId={effectiveWorkflowId}
            workflowDetail={workflowDetail}
            isLoadingWorkflow={isLoadingWorkflow}
            showOpenBatchButton={showOpenBatchButton}
            onNavigate={onNavigate}
          />

          <WorkflowExecutionTimelineSection workflowDetail={workflowDetail} />

          {traces.length > 0 ? (
            <FormSection title={`Execution Traces (${traces.length})`}>
              <DataTable
                variant="grid"
                maxHeight="none"
                columns={traceColumns}
                data={traces}
                getRowId={(t) => t.traceId}
                ariaLabel="Record execution traces"
                emptyIcon={<Activity aria-hidden="true" className="h-5 w-5" />}
                emptyTitle="No traces recorded"
              />
            </FormSection>
          ) : null}
        </div>
      </TechnicalDetailsDisclosure>
    </div>
  );
}

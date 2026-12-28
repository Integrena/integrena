import {
  Card,
  CardContent,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
} from '@integrena/ui';
import type { PaginationState } from '@tanstack/react-table';
import { AlertTriangle } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useBatchQuarantine,
  useOperatorSession,
  useReprocessQuarantine,
} from '../../../application';
import type { DataRecordRawEventLineage, LineageBatchSummary } from '../../../domain';
import {
  AuditedActionDialog,
  RawSnippetSheet,
  type RawSnippetTarget,
} from '../../shared';
import { buildQuarantineColumns } from '../quarantine/quarantine-columns';
import { ALL_QUARANTINE_REASONS, buildQuarantineCsv } from '../quarantine/quarantine-csv';
import { QuarantineRowsCard } from '../quarantine/QuarantineRowsCard';
import { QuarantinedInboundEventsCard } from './QuarantinedInboundEventsCard';

export interface WorkflowQuarantineTabProps {
  readonly batches: readonly LineageBatchSummary[];
  readonly quarantinedEvents?: readonly DataRecordRawEventLineage[];
  readonly isLoadingBatches: boolean;
  readonly canOperate: boolean;
}

export function WorkflowQuarantineTab({
  batches,
  quarantinedEvents = [],
  isLoadingBatches,
  canOperate,
}: WorkflowQuarantineTabProps): React.JSX.Element {
  const { orgUnitId } = useOperatorSession();
  const [selectedBatchOverride, setSelectedBatchOverride] = useState<string>('');
  const [reasonFilter, setReasonFilter] = useState<string>(ALL_QUARANTINE_REASONS);
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 50 });
  const [snippetTarget, setSnippetTarget] = useState<RawSnippetTarget | null>(null);
  const [reprocessOpen, setReprocessOpen] = useState(false);

  const defaultBatch = useMemo(
    () => batches.find((b) => b.quarantinedRowCount > 0) ?? batches[0] ?? null,
    [batches],
  );
  const selectedBatch = useMemo(
    () =>
      batches.find((b) => b.id === selectedBatchOverride) ?? defaultBatch,
    [batches, defaultBatch, selectedBatchOverride],
  );
  const selectedBatchId = selectedBatch?.id ?? '';

  const quarantineQuery = useBatchQuarantine(
    selectedBatchId
      ? {
          batchId: selectedBatchId,
          reasonCode: reasonFilter === ALL_QUARANTINE_REASONS ? undefined : reasonFilter,
          limit: pagination.pageSize,
          offset: pagination.pageIndex * pagination.pageSize,
        }
      : null,
  );
  const reprocessMutation = useReprocessQuarantine();
  const quarantineRows = quarantineQuery.data?.rows ?? [];

  const columns = useMemo(
    () =>
      buildQuarantineColumns({
        selectedBatchId,
        selectedBatchBronzeBytes: undefined,
        onInspectSnippet: setSnippetTarget,
      }),
    [selectedBatchId],
  );

  const handleExportCsv = () => {
    if (quarantineRows.length === 0 || !selectedBatchId) return;
    const csv = buildQuarantineCsv(quarantineRows);
    const blob = new Blob([csv], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = url;
    anchor.download = `quarantine-${selectedBatchId}.csv`;
    anchor.click();
    globalThis.setTimeout(() => URL.revokeObjectURL(url), 1_000);
  };

  if (isLoadingBatches) {
    return <Skeleton className="h-48 w-full rounded-lg" />;
  }

  if (!selectedBatch) {
    if (quarantinedEvents.length > 0) {
      return <QuarantinedInboundEventsCard events={quarantinedEvents} />;
    }
    return (
      <Card>
        <CardContent className="flex flex-col items-center justify-center gap-2 py-12 text-center">
          <AlertTriangle aria-hidden="true" className="h-6 w-6 text-muted-foreground/60" />
          <p className="text-sm font-medium text-foreground">
            No quarantined rows recorded for this workflow execution
          </p>
          <p className="text-xs text-muted-foreground">
            Quarantined validation records appear here when a workflow ingests or validates batch data.
          </p>
        </CardContent>
      </Card>
    );
  }

  const reprocessProblem =
    reprocessMutation.data && !reprocessMutation.data.ok ? reprocessMutation.data.error : null;

  return (
    <div className="space-y-4">
      {quarantinedEvents.length > 0 ? (
        <QuarantinedInboundEventsCard events={quarantinedEvents} />
      ) : null}
      {batches.length > 1 ? (
        <div className="flex items-center gap-2">
          <span className="text-xs font-medium text-muted-foreground">Linked Batch:</span>
          <Select
            value={selectedBatchId}
            onValueChange={(next) => {
              setSelectedBatchOverride(next);
              setReasonFilter(ALL_QUARANTINE_REASONS);
              setPagination((prev) => ({ ...prev, pageIndex: 0 }));
            }}
          >
            <SelectTrigger className="h-8 w-64 font-mono text-xs" aria-label="Select workflow batch">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {batches.map((b) => (
                <SelectItem key={b.id} value={b.id} className="font-mono text-xs">
                  {b.id} ({b.quarantinedRowCount} quarantined)
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
      ) : null}

      <QuarantineRowsCard
        orgUnitId={orgUnitId}
        selectedBatchId={selectedBatchId}
        selectedBatch={selectedBatch}
        quarantineRows={quarantineRows}
        totalCount={quarantineQuery.data?.totalCount ?? 0}
        columns={columns}
        pagination={pagination}
        onPaginationChange={setPagination}
        reasonFilter={reasonFilter}
        onReasonFilterChange={(next) => {
          setReasonFilter(next);
          setPagination((prev) => ({ ...prev, pageIndex: 0 }));
        }}
        isLoading={quarantineQuery.isLoading}
        isError={quarantineQuery.isError}
        problem={quarantineQuery.problem}
        canOperate={canOperate}
        onRetry={() => void quarantineQuery.refetch()}
        onExportCsv={handleExportCsv}
        onOpenReprocess={() => {
          reprocessMutation.reset();
          setReprocessOpen(true);
        }}
      />

      <RawSnippetSheet target={snippetTarget} onClose={() => setSnippetTarget(null)} />

      <AuditedActionDialog
        open={reprocessOpen}
        onOpenChange={setReprocessOpen}
        title="Reprocess Quarantined Rows"
        description="Triggers a durable Temporal reprocessing workflow for the quarantined rows in this batch."
        targetLabel="Batch ID"
        targetId={selectedBatchId}
        confirmLabel="Confirm Reprocess"
        isPending={reprocessMutation.isPending}
        problem={reprocessProblem}
        onConfirm={async ({ reason }) => {
          const res = await reprocessMutation.mutateAsync({ batchId: selectedBatchId, reason });
          return res.ok;
        }}
      />
    </div>
  );
}

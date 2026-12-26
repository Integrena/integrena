import {
  DataTable,
  FormSection,
  LineageTree,
  type LineageTreeNode,
  StatusBadge,
  StatusTone,
  TraceEventTimeline,
  type TraceEventTimelineItem,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Package, Send } from 'lucide-react';
import React from 'react';
import type {
  LineageBatchSummary,
  LineageDeliverySummary,
  LineageSearchResult,
} from '../../../domain';

export interface LineageTraceSectionsProps {
  readonly result: LineageSearchResult;
  readonly submittedQuery: string;
  readonly primaryTraceId: string | null;
  readonly batchColumns: readonly ColumnDef<LineageBatchSummary, unknown>[];
  readonly deliveryColumns: readonly ColumnDef<LineageDeliverySummary, unknown>[];
  readonly replayTreeNodes: readonly LineageTreeNode[];
  readonly traceTimelineItems: readonly TraceEventTimelineItem[];
  readonly onSelectTrace: (traceId: string) => void;
}

export function LineageTraceSections({
  result,
  submittedQuery,
  primaryTraceId,
  batchColumns,
  deliveryColumns,
  replayTreeNodes,
  traceTimelineItems,
  onSelectTrace,
}: LineageTraceSectionsProps): React.JSX.Element {
  return (
    <>
      <FormSection title={`Linked Batches (${result.batches.length})`}>
        <DataTable
          variant="grid"
          maxHeight="none"
          columns={batchColumns}
          data={result.batches}
          getRowId={(b) => b.id}
          ariaLabel="Lineage linked AMI batches"
          emptyIcon={<Package aria-hidden="true" className="h-5 w-5" />}
          emptyTitle="No linked AMI batches found"
        />
      </FormSection>

      <FormSection title={`Stage 3 — Outbound Deliveries (${result.deliveries.length})`}>
        <DataTable
          variant="grid"
          maxHeight="none"
          columns={deliveryColumns}
          data={result.deliveries}
          getRowId={(d) => d.id}
          ariaLabel="Lineage outbound deliveries"
          emptyIcon={<Send aria-hidden="true" className="h-5 w-5" />}
          emptyTitle="No outbound deliveries linked yet"
        />
      </FormSection>

      {replayTreeNodes.length > 0 ? (
        <FormSection title="Replay Trace Ancestry">
          <LineageTree
            nodes={replayTreeNodes}
            activeNodeId={
              result.traces.find((t) => t.traceId === submittedQuery)?.traceId ??
              primaryTraceId ??
              replayTreeNodes[0]?.id ??
              ''
            }
            onSelectNode={onSelectTrace}
          />
        </FormSection>
      ) : null}

      {traceTimelineItems.length > 0 ? (
        <FormSection
          title={`Distributed Trace Ledger (${traceTimelineItems.length})`}
          actions={<StatusBadge label="STRACE" tone={StatusTone.REPLAY} />}
        >
          <TraceEventTimeline events={traceTimelineItems} />
        </FormSection>
      ) : null}
    </>
  );
}

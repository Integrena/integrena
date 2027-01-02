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
import { Globe2, Inbox, Send } from 'lucide-react';
import React from 'react';
import type {
  DataRecordRawEventLineage,
  LineageDeliverySummary,
  LineageGemEntry,
  LineageSearchResult,
} from '../../../domain';

export interface LineageTraceSectionsProps {
  readonly result: LineageSearchResult;
  readonly submittedQuery: string;
  readonly primaryTraceId: string | null;
  readonly rawEventColumns: readonly ColumnDef<DataRecordRawEventLineage, unknown>[];
  readonly gemColumns: readonly ColumnDef<LineageGemEntry, unknown>[];
  readonly deliveryColumns: readonly ColumnDef<LineageDeliverySummary, unknown>[];
  readonly replayTreeNodes: readonly LineageTreeNode[];
  readonly traceTimelineItems: readonly TraceEventTimelineItem[];
  readonly onSelectTrace: (traceId: string) => void;
}

export function LineageTraceSections({
  result,
  submittedQuery,
  primaryTraceId,
  rawEventColumns,
  gemColumns,
  deliveryColumns,
  replayTreeNodes,
  traceTimelineItems,
  onSelectTrace,
}: LineageTraceSectionsProps): React.JSX.Element {
  return (
    <>
      <FormSection title={`Stage 1 — Inbound Raw Events (${result.rawEvents.length})`}>
        <DataTable
          variant="grid"
          maxHeight="none"
          columns={rawEventColumns}
          data={result.rawEvents}
          getRowId={(ev) => ev.id}
          ariaLabel="Lineage inbound raw events"
          emptyIcon={<Inbox aria-hidden="true" className="h-5 w-5" />}
          emptyTitle="No inbound raw events linked yet"
        />
      </FormSection>

      {result.gemEntries.length > 0 ? (
        <FormSection title={`Cross-App Entity Map (${result.gemEntries.length})`}>
          <DataTable
            variant="grid"
            maxHeight="none"
            columns={gemColumns}
            data={result.gemEntries}
            getRowId={(g) => g.id}
            ariaLabel="Lineage global entity map entries"
            emptyIcon={<Globe2 aria-hidden="true" className="h-5 w-5" />}
            emptyTitle="No cross-app mappings found"
          />
        </FormSection>
      ) : null}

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

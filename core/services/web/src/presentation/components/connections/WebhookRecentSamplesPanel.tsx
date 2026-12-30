import {
  Button,
  CopyableIdPill,
  DataTable,
  formatLocalTimestamp,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Radio, RefreshCw } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useRecentWebhookSamples } from '../../../application';
import {
  type WebhookRecentSample,
  WebhookSampleMatchStatus,
} from '../../../domain';
import { ApiProblemBanner } from '../../shared';

export interface WebhookRecentSamplesPanelProps {
  readonly endpointId: string;
  readonly endpointName: string;
  readonly canOperate: boolean;
}

export function WebhookRecentSamplesPanel({
  endpointId,
  endpointName,
  canOperate,
}: WebhookRecentSamplesPanelProps): React.JSX.Element | null {
  const [inspectOpen, setInspectOpen] = useState(false);
  const samplesQuery = useRecentWebhookSamples(endpointId, {
    limit: 5,
    enabled: canOperate && inspectOpen,
  });

  const columns = useMemo<ColumnDef<WebhookRecentSample>[]>(
    () => [
      {
        accessorKey: 'eventType',
        header: 'Event',
        cell: ({ row }) => (
          <code className="font-mono text-xs text-foreground">{row.original.eventType}</code>
        ),
      },
      {
        accessorKey: 'matchStatus',
        header: 'Route Status',
        cell: ({ row }) => (
          <StatusBadge
            tone={
              row.original.matchStatus === WebhookSampleMatchStatus.MATCHED
                ? StatusTone.HEALTHY
                : StatusTone.WARNING
            }
            label={
              row.original.matchStatus === WebhookSampleMatchStatus.MATCHED
                ? 'Matched'
                : 'Unrouted'
            }
          />
        ),
      },
      {
        accessorKey: 'traceId',
        header: 'Trace ID',
        cell: ({ row }) =>
          row.original.traceId ? (
            <CopyableIdPill value={row.original.traceId} truncateLength={20} />
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          ),
      },
      {
        accessorKey: 'receivedAtUtc',
        header: 'Received',
        cell: ({ row }) => (
          <span className="text-xs tabular-nums text-muted-foreground">
            {formatLocalTimestamp(row.original.receivedAtUtc)}
          </span>
        ),
      },
      {
        accessorKey: 'payloadPreview',
        header: 'Scrubbed Preview',
        cell: ({ row }) => (
          <code className="block max-w-xs truncate font-mono text-xs text-muted-foreground">
            {row.original.payloadPreview}
          </code>
        ),
      },
    ],
    [],
  );

  if (!canOperate) return null;

  return (
    <div className="space-y-3 rounded-md border border-border/80 bg-muted/15 p-3.5">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="space-y-0.5">
          <p className="text-xs font-semibold text-foreground">
            Live Sample Capture (Audited)
          </p>
          <p className="text-xs text-muted-foreground">
            Inspect the last 5 PII-scrubbed inbound deliveries received by {endpointName}.
          </p>
        </div>
        <Button
          type="button"
          size="sm"
          variant="outline"
          disabled={samplesQuery.isFetching}
          onClick={() => {
            if (!inspectOpen) setInspectOpen(true);
            else void samplesQuery.refetch();
          }}
          className="gap-1.5"
        >
          <RefreshCw
            aria-hidden="true"
            className={`h-3.5 w-3.5 ${samplesQuery.isFetching ? 'animate-spin' : ''}`}
          />
          <span>{inspectOpen ? 'Refresh Samples' : 'Inspect Recent Samples'}</span>
        </Button>
      </div>

      {inspectOpen ? (
        <>
          <ApiProblemBanner
            problem={samplesQuery.problem}
            onRetry={() => void samplesQuery.refetch()}
          />
          <DataTable
            variant="grid"
            density="compact"
            columns={columns}
            data={[...(samplesQuery.data ?? [])]}
            getRowId={(s) => s.rawEventId}
            ariaLabel={`Recent samples for ${endpointName}`}
            emptyIcon={<Radio aria-hidden="true" className="h-5 w-5" />}
            emptyTitle="No recent webhook deliveries captured yet"
          />
        </>
      ) : null}
    </div>
  );
}

import { Button, CopyableIdPill, StatusBadge } from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { ArrowUpRight } from 'lucide-react';
import type { WorkflowBatchRecord } from '../../../domain';
import { type CockpitNavigateFn, mapOpsStatusTone } from '../../shared';

export function buildWorkflowRecordColumns(
  onNavigate: CockpitNavigateFn,
): readonly ColumnDef<WorkflowBatchRecord, unknown>[] {
  return [
    {
      accessorKey: 'displayKey',
      header: 'Record Key',
      cell: ({ row }) => <CopyableIdPill value={row.original.displayKey} truncateLength={26} />,
    },
    {
      accessorKey: 'secondaryKey',
      header: 'Secondary Key',
      cell: ({ row }) =>
        row.original.secondaryKey ? (
          <span className="font-mono text-xs">{row.original.secondaryKey}</span>
        ) : (
          <span className="text-xs text-muted-foreground">—</span>
        ),
    },
    {
      accessorKey: 'summary',
      header: 'Context',
      cell: ({ row }) => (
        <span className="text-xs text-muted-foreground">{row.original.summary ?? '—'}</span>
      ),
    },
    {
      accessorKey: 'status',
      header: 'Record Status',
      cell: ({ row }) =>
        row.original.status ? (
          <StatusBadge
            label={row.original.status}
            tone={mapOpsStatusTone(row.original.status)}
          />
        ) : (
          <span className="text-xs text-muted-foreground">—</span>
        ),
    },
    {
      accessorKey: 'deliveryStatus',
      header: 'Delivery',
      cell: ({ row }) =>
        row.original.deliveryStatus ? (
          <StatusBadge
            label={row.original.deliveryStatus}
            tone={mapOpsStatusTone(row.original.deliveryStatus)}
          />
        ) : (
          <span className="text-xs text-muted-foreground">—</span>
        ),
    },
    {
      id: 'openRecord',
      header: () => <span className="sr-only">Open Record</span>,
      meta: { stopRowClick: true, cellClassName: 'text-right' },
      cell: ({ row }) => (
        <Button
          type="button"
          variant="ghost"
          size="xs"
          className="gap-1"
          onClick={() =>
            onNavigate({
              to: '/explorer/$entityKey/$recordId',
              entityKey: row.original.entityKey,
              recordId: row.original.recordId,
            })
          }
        >
          <span>Inspect</span>
          <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
        </Button>
      ),
    },
  ];
}

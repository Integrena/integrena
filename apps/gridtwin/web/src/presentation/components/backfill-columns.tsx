/** TanStack DataTable column definitions for Historical Backfill job ledger. */

import { Badge, type ColumnDef, CopyableIdPill, DataTableColumnHeader } from '@integrena/ui';
import type { BackfillJobResult } from '@/domain/twin-models';

export const BACKFILL_JOB_COLUMNS: readonly ColumnDef<BackfillJobResult, unknown>[] = [
  {
    accessorKey: 'jobId',
    header: ({ column }) => <DataTableColumnHeader column={column} title="Job ID" />,
    cell: ({ row }) => <CopyableIdPill value={row.original.jobId} />,
  },
  {
    accessorKey: 'mode',
    header: ({ column }) => <DataTableColumnHeader column={column} title="Mode" />,
    cell: ({ row }) => <span className="text-xs">{row.original.mode}</span>,
  },
  {
    accessorKey: 'status',
    header: ({ column }) => <DataTableColumnHeader column={column} title="Status" />,
    cell: ({ row }) => (
      <Badge variant={row.original.status === 'COMPLETED' ? 'success' : 'destructive'}>
        {row.original.status}
      </Badge>
    ),
  },
  {
    accessorKey: 'intervalsGenerated',
    header: ({ column }) => (
      <DataTableColumnHeader column={column} title="Intervals / Chunks" align="right" />
    ),
    meta: {
      headerClassName: 'text-right',
      cellClassName: 'text-right font-mono text-xs tabular-nums',
    },
    cell: ({ row }) =>
      `${row.original.intervalsGenerated.toLocaleString()} (${row.original.chunksEmitted})`,
  },
  {
    accessorKey: 'normalizerValidRows',
    header: ({ column }) => (
      <DataTableColumnHeader column={column} title="Valid / Quarantined" align="right" />
    ),
    meta: {
      headerClassName: 'text-right',
      cellClassName: 'text-right font-mono text-xs tabular-nums',
    },
    cell: ({ row }) =>
      `${row.original.normalizerValidRows} / ${row.original.normalizerQuarantinedRows}`,
  },
  {
    accessorKey: 'totalTrueKwh',
    header: ({ column }) => (
      <DataTableColumnHeader column={column} title="True / Theft kWh" align="right" />
    ),
    meta: {
      headerClassName: 'text-right',
      cellClassName: 'text-right font-mono text-xs tabular-nums',
    },
    cell: ({ row }) =>
      `${row.original.totalTrueKwh.toFixed(1)} / ${row.original.totalPlantedTheftKwh.toFixed(1)}`,
  },
];

/** TanStack DataTable column definitions for Verification expected outcomes ledger. */

import { XCircle } from 'lucide-react';
import {
  Badge,
  Button,
  type ColumnDef,
  CopyableIdPill,
  DataTableColumnHeader,
} from '@integrena/ui';
import type { VerificationRecord } from '@/domain/twin-models';

export interface VerificationColumnActions {
  readonly isClearPending: boolean;
  readonly onClear: (scenarioRunId: string) => void;
}

export function buildVerificationColumns(
  actions: VerificationColumnActions,
): readonly ColumnDef<VerificationRecord, unknown>[] {
  return [
    {
      accessorKey: 'scenarioRunId',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Run ID" />,
      cell: ({ row }) => <CopyableIdPill value={row.original.scenarioRunId} />,
    },
    {
      accessorKey: 'rootCauseCode',
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Scenario & Root Cause" />
      ),
      cell: ({ row }) => (
        <div>
          <div className="font-mono text-xs font-medium">{row.original.rootCauseCode}</div>
          <div className="text-xs text-muted-foreground">{row.original.notes}</div>
        </div>
      ),
    },
    {
      accessorKey: 'status',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Status" />,
      cell: ({ row }) => (
        <Badge variant={row.original.status === 'ACTIVE' ? 'warning' : 'success'}>
          {row.original.status}
        </Badge>
      ),
    },
    {
      accessorKey: 'expectedActionKind',
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Expected / Forbidden Actions" />
      ),
      cell: ({ row }) => (
        <div className="space-y-1 text-xs">
          <div className="font-mono text-foreground">{row.original.expectedActionKind}</div>
          {row.original.forbiddenActions.length > 0 ? (
            <div className="font-mono text-destructive">
              Forbidden: {row.original.forbiddenActions.join(', ')}
            </div>
          ) : null}
        </div>
      ),
    },
    {
      id: 'oracle',
      enableSorting: false,
      header: () => <span>Expected Metrics</span>,
      meta: { cellClassName: 'font-mono text-xs tabular-nums' },
      cell: ({ row }) =>
        Object.entries(row.original.quantitativeOracle)
          .map(([k, v]) => `${k}=${v}`)
          .join(', '),
    },
    {
      id: 'action',
      enableSorting: false,
      header: () => <span className="block text-right">Action</span>,
      meta: { headerClassName: 'text-right', cellClassName: 'text-right', stopRowClick: true },
      cell: ({ row }) =>
        row.original.status === 'ACTIVE' ? (
          <Button
            type="button"
            size="sm"
            variant="outline"
            disabled={actions.isClearPending}
            onClick={() => actions.onClear(row.original.scenarioRunId)}
          >
            <XCircle aria-hidden="true" className="mr-1 h-3.5 w-3.5" />
            Clear
          </Button>
        ) : (
          <span className="text-xs text-muted-foreground">Cleared</span>
        ),
    },
  ];
}

import { Button, DataTableColumnHeader, StatusBadge } from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { RotateCcw } from 'lucide-react';
import {
  NotificationChannel,
  type NotificationDeliveryItem,
  NotificationDeliveryStatus,
} from '../../../domain';
import { getCategoryBadgeClass, mapOpsStatusTone } from '../../shared';

export interface BuildNotificationDeliveryColumnsArgs {
  readonly canOperate: boolean;
  readonly onRequestRetry: (delivery: NotificationDeliveryItem) => void;
}

export function buildNotificationDeliveryColumns({
  canOperate,
  onRequestRetry,
}: BuildNotificationDeliveryColumnsArgs): ColumnDef<NotificationDeliveryItem>[] {
  return [
    {
      accessorKey: 'routeName',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Route" />,
      cell: ({ row }) => (
        <span className="text-sm font-semibold text-brand-ink">{row.original.routeName}</span>
      ),
    },
    {
      accessorKey: 'channel',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Channel" />,
      cell: ({ row }) => (
        <span
          className={`inline-flex items-center whitespace-nowrap rounded-md border px-2 py-0.5 text-xs font-medium ${getCategoryBadgeClass(row.original.channel)}`}
        >
          {row.original.channel}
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
      accessorKey: 'httpStatus',
      size: 90,
      header: ({ column }) => <DataTableColumnHeader column={column} title="HTTP" align="right" />,
      meta: { headerClassName: 'w-24 text-right', cellClassName: 'w-24 text-right' },
      cell: ({ row }) => (
        <span className="whitespace-nowrap text-sm tabular-nums text-muted-foreground">
          {row.original.httpStatus ?? '—'}
        </span>
      ),
    },
    {
      accessorKey: 'attemptCount',
      size: 100,
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Attempts" align="right" />
      ),
      meta: { headerClassName: 'w-24 text-right', cellClassName: 'w-24 text-right' },
      cell: ({ row }) => (
        <span className="whitespace-nowrap text-sm tabular-nums text-foreground">
          {row.original.attemptCount}
        </span>
      ),
    },
    {
      id: 'error',
      header: 'Error / Detail',
      cell: ({ row }) => (
        <span
          title={row.original.errorMessage ?? row.original.errorCode ?? undefined}
          className="block max-w-72 truncate text-sm text-muted-foreground"
        >
          {row.original.errorMessage ?? row.original.errorCode ?? '—'}
        </span>
      ),
    },
    {
      id: 'action',
      size: 96,
      header: () => <span className="sr-only">Action</span>,
      enableSorting: false,
      meta: {
        stopRowClick: true,
        headerClassName: 'w-24 text-right',
        cellClassName: 'w-24 text-right whitespace-nowrap',
      },
      cell: ({ row }) => {
        const d = row.original;
        if (
          d.status !== NotificationDeliveryStatus.FAILED ||
          d.channel === NotificationChannel.IN_APP
        ) {
          return null;
        }
        return (
          <Button
            type="button"
            variant="outline"
            size="xs"
            className="gap-1"
            disabled={!canOperate}
            onClick={() => onRequestRetry(d)}
          >
            <RotateCcw aria-hidden="true" className="h-3 w-3" />
            Retry
          </Button>
        );
      },
    },
  ];
}

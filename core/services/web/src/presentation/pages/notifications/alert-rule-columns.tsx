import {
  Button,
  DataTableColumnHeader,
  StatusBadge,
  StatusSwitchCell,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Pencil, Trash2 } from 'lucide-react';
import type { NotificationRouteItem } from '../../../domain';
import { getCategoryBadgeClass, mapOpsStatusTone } from '../../shared';

export interface BuildAlertRuleColumnsArgs {
  readonly canAdmin: boolean;
  readonly isUpsertPending: boolean;
  readonly onToggleEnabled: (route: NotificationRouteItem, nextEnabled: boolean) => void;
  readonly onEdit: (route: NotificationRouteItem) => void;
  readonly onRequestDelete: (route: NotificationRouteItem) => void;
}

export function buildAlertRuleColumns({
  canAdmin,
  isUpsertPending,
  onToggleEnabled,
  onEdit,
  onRequestDelete,
}: BuildAlertRuleColumnsArgs): ColumnDef<NotificationRouteItem>[] {
  return [
    {
      accessorKey: 'name',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Rule Name" />,
      cell: ({ row }) => (
        <div className="min-w-0 max-w-64 space-y-0.5">
          <div title={row.original.name} className="truncate text-sm font-semibold text-brand-ink">
            {row.original.name}
          </div>
          <div title={row.original.eventType} className="truncate text-xs text-muted-foreground">
            {row.original.eventType}
          </div>
        </div>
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
      accessorKey: 'minSeverity',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Min Severity" />,
      cell: ({ row }) => (
        <StatusBadge
          label={row.original.minSeverity}
          tone={mapOpsStatusTone(row.original.minSeverity)}
        />
      ),
    },
    {
      accessorKey: 'cooldownSeconds',
      size: 110,
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Cooldown" align="right" />
      ),
      meta: { headerClassName: 'w-28 text-right', cellClassName: 'w-28 text-right' },
      cell: ({ row }) => (
        <span className="whitespace-nowrap text-sm tabular-nums text-muted-foreground">
          {row.original.cooldownSeconds}s
        </span>
      ),
    },
    {
      accessorKey: 'enabled',
      size: 100,
      header: 'Enabled',
      meta: { stopRowClick: true },
      cell: ({ row }) => (
        <StatusSwitchCell
          checked={row.original.enabled}
          disabled={!canAdmin || isUpsertPending}
          label={`Toggle rule ${row.original.name}`}
          activeLabel="On"
          inactiveLabel="Off"
          onToggle={(checked) => onToggleEnabled(row.original, checked)}
        />
      ),
    },
    {
      accessorKey: 'nonSuppressible',
      header: 'Policy',
      cell: ({ row }) =>
        row.original.nonSuppressible ? (
          <span className="inline-flex items-center whitespace-nowrap rounded-md border border-status-critical-border bg-status-critical-bg px-2 py-0.5 text-xs font-medium text-status-critical-fg">
            Non-Suppressible
          </span>
        ) : (
          <span className="whitespace-nowrap text-sm text-muted-foreground">Standard</span>
        ),
    },
    ...(canAdmin
      ? [
          {
            id: 'actions',
            size: 80,
            header: () => <span className="sr-only">Actions</span>,
            enableSorting: false,
            meta: {
              stopRowClick: true,
              headerClassName: 'w-20 text-right',
              cellClassName: 'w-20 text-right whitespace-nowrap',
            },
            cell: ({ row }: { readonly row: { readonly original: NotificationRouteItem } }) => {
              const r = row.original;
              return (
                <div className="inline-flex items-center justify-end gap-0.5">
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    className="text-muted-foreground hover:text-foreground"
                    aria-label={`Edit rule ${r.name}`}
                    onClick={() => onEdit(r)}
                  >
                    <Pencil aria-hidden="true" className="h-3.5 w-3.5" />
                  </Button>
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    className="text-muted-foreground hover:bg-destructive/10 hover:text-destructive"
                    aria-label={`Delete rule ${r.name}`}
                    onClick={() => onRequestDelete(r)}
                  >
                    <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
                  </Button>
                </div>
              );
            },
          } satisfies ColumnDef<NotificationRouteItem>,
        ]
      : []),
  ];
}

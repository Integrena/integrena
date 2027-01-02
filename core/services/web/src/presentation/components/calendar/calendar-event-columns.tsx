import {
  Button,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Trash2 } from 'lucide-react';
import {
  CalendarEventKind,
  type CalendarEventKindValue,
  type OperationalCalendarEvent,
} from '../../../domain';
import { CALENDAR_KIND_LABELS } from './AddCalendarEventSheet';

const CALENDAR_KIND_BADGE_CLASSES: Readonly<Record<CalendarEventKindValue, string>> = {
  [CalendarEventKind.PUBLIC_HOLIDAY]:
    'border-violet-200 bg-violet-100/75 text-violet-800 dark:border-violet-500/35 dark:bg-violet-500/18 dark:text-violet-200',
  [CalendarEventKind.OBSERVANCE]:
    'border-teal-200 bg-teal-100/75 text-teal-800 dark:border-teal-500/35 dark:bg-teal-500/18 dark:text-teal-200',
  [CalendarEventKind.EMERGENCY_MORATORIUM]:
    'border-status-critical-border bg-status-critical-bg text-status-critical-fg',
  [CalendarEventKind.OPERATIONAL_BLACKOUT]:
    'border-amber-200 bg-amber-100/75 text-amber-900 dark:border-amber-500/35 dark:bg-amber-500/18 dark:text-amber-200',
};

export function buildCalendarEventColumns(params: {
  readonly canAdmin: boolean;
  readonly isMutating: boolean;
  readonly onRequestDelete: (event: OperationalCalendarEvent) => void;
}): ColumnDef<OperationalCalendarEvent>[] {
  const { canAdmin, isMutating, onRequestDelete } = params;
  const base: ColumnDef<OperationalCalendarEvent>[] = [
    {
      accessorKey: 'eventDate',
      size: 130,
      header: ({ column }) => <DataTableColumnHeader column={column} title="Date" />,
      cell: ({ row }) => (
        <span className="whitespace-nowrap text-sm font-semibold tabular-nums text-brand-ink">
          {row.original.eventDate}
        </span>
      ),
    },
    {
      accessorKey: 'name',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Event Name" />,
      cell: ({ row }) => (
        <span
          title={row.original.name}
          className="block max-w-md truncate text-sm font-medium text-foreground"
        >
          {row.original.name}
        </span>
      ),
    },
    {
      accessorKey: 'kind',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Category" />,
      cell: ({ row }) => (
        <span
          className={`inline-flex items-center whitespace-nowrap rounded-md border px-2 py-0.5 text-xs font-medium ${CALENDAR_KIND_BADGE_CLASSES[row.original.kind]}`}
        >
          {CALENDAR_KIND_LABELS[row.original.kind] ?? row.original.kind}
        </span>
      ),
    },
    {
      accessorKey: 'scopeKey',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Scope" />,
      cell: ({ row }) =>
        row.original.scopeKey ? (
          <span className="whitespace-nowrap text-sm font-medium text-foreground/85">
            {row.original.scopeKey}
          </span>
        ) : (
          <span className="whitespace-nowrap text-sm text-muted-foreground">Organization-wide</span>
        ),
    },
    {
      accessorKey: 'createdAtUtc',
      size: 140,
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Added" align="right" />
      ),
      meta: { headerClassName: 'w-36 text-right', cellClassName: 'w-36 text-right' },
      cell: ({ row }) => (
        <span
          title={`${formatLocalTimestamp(row.original.createdAtUtc)} (${formatUtcTimestamp(row.original.createdAtUtc)})`}
          className="whitespace-nowrap text-sm tabular-nums text-muted-foreground"
        >
          {formatRelativeTime(row.original.createdAtUtc)}
        </span>
      ),
    },
  ];
  if (canAdmin) {
    base.push({
      id: 'actions',
      size: 56,
      header: () => <span className="sr-only">Actions</span>,
      enableSorting: false,
      meta: {
        stopRowClick: true,
        headerClassName: 'w-14 text-right',
        cellClassName: 'w-14 text-right whitespace-nowrap',
      },
      cell: ({ row }) => (
        <Button
          type="button"
          size="icon-xs"
          variant="ghost"
          className="text-muted-foreground hover:bg-destructive/10 hover:text-destructive"
          disabled={isMutating}
          aria-label={`Remove ${row.original.name}`}
          onClick={() => onRequestDelete(row.original)}
        >
          <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
        </Button>
      ),
    });
  }
  return base;
}

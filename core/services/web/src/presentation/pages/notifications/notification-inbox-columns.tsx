import {
  Button,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Check, CheckCheck, ChevronRight } from 'lucide-react';
import {
  AlertCategory,
  type AlertCategoryValue,
  type NotificationInboxItem,
} from '../../../domain';
import {
  type CockpitNavigateFn,
  getCategoryBadgeClass,
  mapOpsStatusTone,
  stripSeverityPrefix,
} from '../../shared';

export const CATEGORY_LABELS: Readonly<Record<AlertCategoryValue, string>> = {
  [AlertCategory.OUTAGE]: 'Outage',
  [AlertCategory.DATA_QUALITY]: 'Data Quality',
  [AlertCategory.SYNC]: 'Sync',
  [AlertCategory.REPLAY]: 'Replay',
  [AlertCategory.SECURITY]: 'Security',
  [AlertCategory.SYSTEM]: 'System',
};

export function getInboxRowClassName(item: NotificationInboxItem): string | undefined {
  if (item.isRead) {
    return 'opacity-80 hover:opacity-100';
  }
  return undefined;
}

export interface BuildInboxColumnsArgs {
  readonly markingReadId: string | null;
  readonly acknowledgingId: string | null;
  readonly onMarkRead: (id: string) => void;
  readonly onAcknowledge: (id: string) => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function buildNotificationInboxColumns({
  markingReadId,
  acknowledgingId,
  onMarkRead,
  onAcknowledge,
  onNavigate,
}: BuildInboxColumnsArgs): ColumnDef<NotificationInboxItem>[] {
  return [
    {
      accessorKey: 'title',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Alert" />,
      cell: ({ row }) => {
        const item = row.original;
        const cleanTitle = stripSeverityPrefix(item.title);
        return (
          <div className="flex min-w-0 max-w-md items-start gap-2.5">
            <span
              aria-hidden="true"
              className={`mt-1.5 h-2 w-2 shrink-0 rounded-full ${
                item.isRead ? 'bg-transparent' : 'bg-primary'
              }`}
            />
            <div className="min-w-0 space-y-0.5">
              <div className="flex items-center gap-2">
                <span
                  title={cleanTitle}
                  className={`truncate text-sm leading-snug decoration-brand-ink/40 underline-offset-2 group-hover:underline ${
                    item.isRead
                      ? 'font-medium text-foreground/85'
                      : 'font-semibold text-brand-ink'
                  }`}
                >
                  {cleanTitle}
                </span>
                {item.suppressedCount > 0 ? (
                  <span
                    title={`+${item.suppressedCount} duplicate alerts coalesced during cooldown`}
                    className="inline-flex shrink-0 items-center whitespace-nowrap rounded-md border border-border/80 bg-muted/70 px-1.5 py-0.5 text-[0.6875rem] font-medium tabular-nums text-muted-foreground"
                  >
                    +{item.suppressedCount}
                  </span>
                ) : null}
              </div>
              <p title={item.eventType} className="truncate font-mono text-xs text-muted-foreground">
                {item.eventType}
              </p>
            </div>
          </div>
        );
      },
    },
    {
      accessorKey: 'category',
      size: 130,
      header: ({ column }) => <DataTableColumnHeader column={column} title="Category" />,
      cell: ({ row }) => (
        <span
          className={`inline-flex items-center whitespace-nowrap rounded-md border px-2 py-0.5 text-xs font-medium ${getCategoryBadgeClass(row.original.category)}`}
        >
          {CATEGORY_LABELS[row.original.category] ?? row.original.category}
        </span>
      ),
    },
    {
      accessorKey: 'severity',
      size: 120,
      header: ({ column }) => <DataTableColumnHeader column={column} title="Severity" />,
      cell: ({ row }) => (
        <StatusBadge
          label={row.original.severity}
          tone={mapOpsStatusTone(row.original.severity)}
        />
      ),
    },
    {
      accessorKey: 'createdAt',
      size: 140,
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Time" align="right" />
      ),
      meta: { headerClassName: 'w-36 text-right', cellClassName: 'w-36 text-right' },
      cell: ({ row }) => {
        const item = row.original;
        return (
          <div
            title={`${formatLocalTimestamp(item.createdAt)} (${formatUtcTimestamp(item.createdAt)}) · ${item.eventType}`}
            className="space-y-0.5 whitespace-nowrap"
          >
            <div className="text-sm font-medium tabular-nums text-foreground/85">
              {formatRelativeTime(item.createdAt)}
            </div>
            {item.acknowledgedAt ? (
              <div className="text-xs text-status-healthy-fg">Acknowledged</div>
            ) : !item.isRead ? (
              <div className="text-xs text-muted-foreground">Unread</div>
            ) : null}
          </div>
        );
      },
    },
    {
      id: 'actions',
      size: 104,
      header: () => <span className="sr-only">Actions</span>,
      enableSorting: false,
      meta: {
        stopRowClick: true,
        headerClassName: 'w-24 text-right',
        cellClassName: 'w-24 text-right whitespace-nowrap',
      },
      cell: ({ row }) => {
        const item = row.original;
        return (
          <div className="inline-flex items-center justify-end gap-0.5">
            {!item.isRead ? (
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                className="text-muted-foreground hover:text-foreground"
                aria-label={`Mark read: ${stripSeverityPrefix(item.title)}`}
                title="Mark read"
                disabled={markingReadId === item.id}
                onClick={() => onMarkRead(item.id)}
              >
                <Check aria-hidden="true" className="h-3.5 w-3.5" />
              </Button>
            ) : null}
            {!item.acknowledgedAt ? (
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                className="text-muted-foreground hover:text-foreground"
                aria-label={`Acknowledge: ${stripSeverityPrefix(item.title)}`}
                title="Acknowledge"
                disabled={acknowledgingId === item.id}
                onClick={() => onAcknowledge(item.id)}
              >
                <CheckCheck aria-hidden="true" className="h-3.5 w-3.5" />
              </Button>
            ) : null}
            <Button
              type="button"
              variant="ghost"
              size="icon-xs"
              className="text-muted-foreground/60 hover:text-foreground"
              aria-label="Inspect"
              title="Open alert detail"
              onClick={() =>
                onNavigate({ to: '/notifications/$notificationId', notificationId: item.id })
              }
            >
              <ChevronRight aria-hidden="true" className="h-4 w-4" />
            </Button>
          </div>
        );
      },
    },
  ];
}

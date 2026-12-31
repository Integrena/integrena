import {
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { CalendarClock, ChevronRight, Clock, Play, RotateCcw, Zap } from 'lucide-react';
import { WorkflowExecutionStatus, WorkflowLinkStatus, WorkflowTriggerKind } from '../../../domain';
import { formatDurationCompact, getCategoryBadgeClass, mapOpsStatusTone } from '../../shared';
import { formatTriggerKindLabel } from './workflow-helpers';
import type { WorkflowRunRow } from './workflow-run-row-mappers';

export {
  mapExecutionSummaryToRunRow,
  mapWorkflowLinkToRunRow,
  type WorkflowRunRow,
} from './workflow-run-row-mappers';

export function getWorkflowRunRowClassName(row: WorkflowRunRow): string | undefined {
  if (
    row.status === WorkflowExecutionStatus.FAILED ||
    row.status === WorkflowExecutionStatus.TIMED_OUT ||
    row.status === WorkflowExecutionStatus.TERMINATED ||
    row.status === WorkflowLinkStatus.EXPIRED
  ) {
    return 'bg-status-critical-bg/55 hover:bg-status-critical-bg/85';
  }
  if (row.status === WorkflowExecutionStatus.RUNNING || row.status === WorkflowLinkStatus.WAITING) {
    return 'bg-status-replay-bg/35 hover:bg-status-replay-bg/60';
  }
  return undefined;
}

export interface BuildWorkflowRunColumnsOptions {
  readonly showTagsAndQueue?: boolean;
  readonly showRecords?: boolean;
}

export function buildWorkflowRunColumns(
  options: BuildWorkflowRunColumnsOptions = {},
): ColumnDef<WorkflowRunRow>[] {
  const { showTagsAndQueue = true, showRecords = true } = options;

  const columns: ColumnDef<WorkflowRunRow>[] = [
    {
      accessorKey: 'displayName',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow" />,
      cell: ({ row }) => {
        const item = row.original;
        return (
          <div className="min-w-0 max-w-96 space-y-0.5">
            <div className="flex min-w-0 items-center gap-2">
              {item.relationBadge ? (
                <span className="inline-flex shrink-0 items-center rounded bg-muted px-1.5 py-0.5 font-mono text-[0.625rem] font-semibold uppercase leading-none text-muted-foreground">
                  {item.relationBadge}
                </span>
              ) : null}
              <span
                title={`${item.displayName} (${item.workflowType})`}
                className={
                  item.workflowId
                    ? 'truncate text-sm font-semibold leading-snug text-brand-ink decoration-brand-ink/40 underline-offset-2 group-hover:underline'
                    : 'truncate text-sm font-medium leading-snug text-foreground'
                }
              >
                {item.displayName}
              </span>
            </div>
            {item.subtitle ? (
              <div
                title={item.workflowId ?? undefined}
                className="truncate font-mono text-xs text-muted-foreground"
              >
                {item.subtitle}
              </div>
            ) : null}
          </div>
        );
      },
    },
  ];

  if (showTagsAndQueue) {
    columns.push({
      accessorKey: 'tags',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Tags & Queue" />,
      cell: ({ row }) => (
        <div className="min-w-0 space-y-1 whitespace-nowrap">
          {row.original.tags.length > 0 ? (
            <div className="flex flex-wrap items-center gap-1">
              {row.original.tags.map((tag) => (
                <span
                  key={tag}
                  className={`inline-flex items-center rounded border px-1.5 py-0.5 font-mono text-[0.6875rem] font-medium leading-none ${getCategoryBadgeClass(tag)}`}
                >
                  {tag}
                </span>
              ))}
            </div>
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          )}
          {row.original.taskQueue ? (
            <div className="font-mono text-xs text-muted-foreground">{row.original.taskQueue}</div>
          ) : null}
        </div>
      ),
    });
  }

  columns.push(
    {
      accessorKey: 'triggerLabel',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Trigger" />,
      cell: ({ row }) => {
        const label = row.original.triggerLabel || formatTriggerKindLabel(WorkflowTriggerKind.EVENT);
        const lower = label.toLowerCase();
        const isScheduled = lower.includes('sched');
        const isReplay = lower.includes('replay');
        const isManual = lower.includes('man');
        return (
          <div className="flex items-center gap-2 whitespace-nowrap">
            <span
              aria-hidden="true"
              className={`inline-flex h-6 w-6 shrink-0 items-center justify-center rounded-md ${
                isScheduled
                  ? 'bg-accent text-brand-ink'
                  : isReplay || isManual
                    ? 'bg-status-replay-bg text-status-replay-fg'
                    : 'bg-status-healthy-bg text-status-healthy-fg'
              }`}
            >
              {isScheduled ? (
                <CalendarClock className="h-3.5 w-3.5" />
              ) : isReplay ? (
                <RotateCcw className="h-3.5 w-3.5" />
              ) : isManual ? (
                <Play className="h-3.5 w-3.5" />
              ) : (
                <Zap className="h-3.5 w-3.5" />
              )}
            </span>
            <span className="text-sm font-medium text-foreground/90">{label}</span>
          </div>
        );
      },
    },
    {
      accessorKey: 'status',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Status" />,
      cell: ({ row }) =>
        row.original.status ? (
          <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
        ) : (
          <span className="text-xs text-muted-foreground">—</span>
        ),
    },
  );

  if (showRecords) {
    columns.push({
      accessorKey: 'recordsSummary',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Records" />,
      cell: ({ row }) => {
        const text = row.original.recordsSummary;
        if (!text) {
          return <span className="text-xs text-muted-foreground">—</span>;
        }
        const isNoOp =
          text.toLowerCase().includes('no new data') || text.toLowerCase().includes('up to date');
        return (
          <span
            className={
              isNoOp
                ? 'whitespace-nowrap text-xs font-medium text-muted-foreground'
                : 'whitespace-nowrap font-mono text-xs font-medium tabular-nums text-foreground/90'
            }
          >
            {text}
          </span>
        );
      },
    });
  }

  columns.push(
    {
      accessorKey: 'startTimeUtc',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Time" align="right" />,
      meta: { headerClassName: 'text-right', cellClassName: 'text-right' },
      cell: ({ row }) => {
        const item = row.original;
        if (item.status === WorkflowLinkStatus.WAITING && item.expiresAtUtc) {
          return (
            <span
              className="inline-flex items-center justify-end gap-1 whitespace-nowrap text-xs font-medium text-status-warning-fg"
              title={`${formatLocalTimestamp(item.expiresAtUtc)} (${formatUtcTimestamp(item.expiresAtUtc)})`}
            >
              <Clock aria-hidden="true" className="h-3 w-3" />
              <span>{`Expires ${formatRelativeTime(item.expiresAtUtc)}`}</span>
            </span>
          );
        }
        return (
          <div
            title={`${formatLocalTimestamp(item.startTimeUtc)} (${formatUtcTimestamp(item.startTimeUtc)})`}
            className="space-y-0.5 whitespace-nowrap"
          >
            <div className="text-sm font-medium tabular-nums text-foreground/85">
              {formatRelativeTime(item.startTimeUtc)}
            </div>
            {item.executionDurationMs !== null && item.executionDurationMs !== undefined ? (
              <div className="text-xs tabular-nums text-muted-foreground">
                {formatDurationCompact(item.executionDurationMs)}
              </div>
            ) : null}
          </div>
        );
      },
    },
    {
      id: '_open',
      size: 36,
      header: () => <span className="sr-only">Open</span>,
      meta: { headerClassName: 'w-9', cellClassName: 'w-9 text-right' },
      cell: ({ row }) =>
        row.original.workflowId ? (
          <ChevronRight
            aria-hidden="true"
            className="ml-auto h-4 w-4 text-muted-foreground/45 transition-colors group-hover:text-foreground"
          />
        ) : null,
    },
  );

  return columns;
}

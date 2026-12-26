import {
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { CalendarClock, ChevronRight, Play, Zap } from 'lucide-react';
import { type WorkflowExecutionSummary, WorkflowExecutionStatus } from '../../../domain';
import {
  formatDurationCompact,
  mapOpsStatusTone,
  resolveWorkflowCategoryChip,
} from '../../shared';
import { formatCategoryLabel } from './workflow-helpers';

export function getWorkflowRunRowClassName(run: WorkflowExecutionSummary): string | undefined {
  if (
    run.status === WorkflowExecutionStatus.FAILED ||
    run.status === WorkflowExecutionStatus.TIMED_OUT ||
    run.status === WorkflowExecutionStatus.TERMINATED
  ) {
    return 'bg-status-critical-bg/55 hover:bg-status-critical-bg/85';
  }
  if (run.status === WorkflowExecutionStatus.RUNNING) {
    return 'bg-status-replay-bg/35 hover:bg-status-replay-bg/60';
  }
  return undefined;
}

export function buildWorkflowRunColumns(): ColumnDef<WorkflowExecutionSummary>[] {
  return [
    {
      accessorKey: 'workflowType',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow" />,
      cell: ({ row }) => {
        const run = row.original;
        const primaryName = run.displayName ?? run.workflowType;
        const chip = resolveWorkflowCategoryChip(run.category);
        return (
          <div className="flex min-w-0 max-w-96 items-center gap-3">
            <span
              className={`inline-flex h-6 min-w-11 shrink-0 items-center justify-center rounded-md border px-2 font-mono text-[0.6875rem] font-semibold ${chip.className}`}
            >
              {chip.code}
            </span>
            <div className="min-w-0 space-y-0.5">
              <div
                title={`${primaryName} (${run.workflowType})`}
                className="truncate text-sm font-semibold leading-snug text-brand-ink decoration-brand-ink/40 underline-offset-2 group-hover:underline"
              >
                {primaryName}
              </div>
              {run.targetSummary ? (
                <div title={run.workflowId} className="truncate text-xs text-muted-foreground">
                  {run.targetSummary}
                </div>
              ) : null}
            </div>
          </div>
        );
      },
    },
    {
      accessorKey: 'category',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Category & Queue" />,
      cell: ({ row }) => (
        <div className="min-w-0 space-y-0.5 whitespace-nowrap">
          <div className="text-sm font-medium text-foreground">
            {formatCategoryLabel(row.original.category)}
          </div>
          <div className="font-mono text-xs text-muted-foreground">{row.original.taskQueue}</div>
        </div>
      ),
    },
    {
      accessorKey: 'triggerLabel',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Trigger" />,
      cell: ({ row }) => {
        const label = row.original.triggerLabel ?? 'Event';
        const lower = label.toLowerCase();
        const isScheduled = lower.includes('sched');
        const isManual = lower.includes('man') || lower.includes('replay');
        return (
          <div className="flex items-center gap-2 whitespace-nowrap">
            <span
              aria-hidden="true"
              className={`inline-flex h-6 w-6 shrink-0 items-center justify-center rounded-md ${
                isScheduled
                  ? 'bg-accent text-brand-ink'
                  : isManual
                    ? 'bg-status-replay-bg text-status-replay-fg'
                    : 'bg-status-healthy-bg text-status-healthy-fg'
              }`}
            >
              {isScheduled ? (
                <CalendarClock className="h-3.5 w-3.5" />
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
      cell: ({ row }) => (
        <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
      ),
    },
    {
      accessorKey: 'startTimeUtc',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Time" align="right" />,
      meta: { headerClassName: 'text-right', cellClassName: 'text-right' },
      cell: ({ row }) => (
        <div
          title={`${formatLocalTimestamp(row.original.startTimeUtc)} (${formatUtcTimestamp(row.original.startTimeUtc)})`}
          className="space-y-0.5 whitespace-nowrap"
        >
          <div className="text-sm font-medium tabular-nums text-foreground/85">
            {formatRelativeTime(row.original.startTimeUtc)}
          </div>
          <div className="text-xs tabular-nums text-muted-foreground">
            {formatDurationCompact(row.original.executionDurationMs)}
          </div>
        </div>
      ),
    },
    {
      id: '_open',
      size: 36,
      header: () => <span className="sr-only">Open</span>,
      meta: { headerClassName: 'w-9', cellClassName: 'w-9 text-right' },
      cell: () => (
        <ChevronRight
          aria-hidden="true"
          className="ml-auto h-4 w-4 text-muted-foreground/45 transition-colors group-hover:text-foreground"
        />
      ),
    },
  ];
}

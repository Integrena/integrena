import {
  Button,
  DataTable,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { ApiProblem } from '@integrena/ui/network';
import type { ColumnDef } from '@tanstack/react-table';
import { ArrowRight, ChevronRight } from 'lucide-react';
import React, { useMemo } from 'react';
import { type WorkflowExecutionSummary, WorkflowExecutionStatus } from '../../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatDurationCompact,
  mapOpsStatusTone,
  resolveWorkflowCategoryChip,
} from '../../shared';

export interface RecentActivitySectionProps {
  readonly workflows: readonly WorkflowExecutionSummary[];
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly onRetry: () => void;
  readonly onNavigate: CockpitNavigateFn;
}

function getActivityRowClassName(run: WorkflowExecutionSummary): string | undefined {
  if (
    run.status === WorkflowExecutionStatus.FAILED ||
    run.status === WorkflowExecutionStatus.TIMED_OUT ||
    run.status === WorkflowExecutionStatus.TERMINATED
  ) {
    return 'bg-status-critical-bg/45 hover:bg-status-critical-bg/75';
  }
  return undefined;
}

export function RecentActivitySection({
  workflows,
  isLoading,
  problem,
  onRetry,
  onNavigate,
}: RecentActivitySectionProps): React.JSX.Element {
  const activityColumns = useMemo<ColumnDef<WorkflowExecutionSummary>[]>(
    () => [
      {
        accessorKey: 'workflowType',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow" />,
        cell: ({ row }) => {
          const run = row.original;
          const primaryName = run.displayName ?? run.workflowType;
          const chip = resolveWorkflowCategoryChip(run.category);
          return (
            <div className="flex min-w-0 max-w-md items-center gap-3">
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
                <div title={run.workflowId} className="truncate text-xs text-muted-foreground">
                  {run.targetSummary ?? run.workflowId}
                </div>
              </div>
            </div>
          );
        },
      },
      {
        accessorKey: 'taskQueue',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Queue" />,
        size: 160,
        cell: ({ row }) => (
          <span className="whitespace-nowrap text-sm text-muted-foreground">
            {row.original.taskQueue}
          </span>
        ),
      },
      {
        accessorKey: 'status',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Status" />,
        size: 140,
        cell: ({ row }) => (
          <StatusBadge
            label={row.original.status}
            tone={mapOpsStatusTone(row.original.status)}
          />
        ),
      },
      {
        accessorKey: 'startTimeUtc',
        header: ({ column }) => (
          <DataTableColumnHeader column={column} title="Time" align="right" />
        ),
        size: 150,
        meta: { headerClassName: 'w-36 text-right', cellClassName: 'w-36 text-right' },
        cell: ({ row }) =>
          row.original.startTimeUtc ? (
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
          ) : (
            <span className="text-sm text-muted-foreground">—</span>
          ),
      },
      {
        id: 'open',
        header: () => <span className="sr-only">Inspect</span>,
        size: 36,
        enableSorting: false,
        meta: { headerClassName: 'w-9', cellClassName: 'w-9 text-right' },
        cell: () => (
          <ChevronRight
            aria-hidden="true"
            className="ml-auto h-4 w-4 text-muted-foreground/45 transition-colors group-hover:text-foreground"
          />
        ),
      },
    ],
    [],
  );

  return (
    <section aria-label="Recent Activity" className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="text-base font-semibold tracking-tight text-foreground">Recent Activity</h2>
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className="h-8 gap-1 text-xs"
          onClick={() => onNavigate({ to: '/workflows' })}
        >
          <span>View all</span>
          <ArrowRight aria-hidden="true" className="h-3.5 w-3.5" />
        </Button>
      </div>

      <ApiProblemBanner
        problem={problem}
        onRetry={onRetry}
        titlePrefix="Recent Workflow Activity Failed"
      />

      <DataTable
        variant="grid"
        density="comfortable"
        maxHeight="none"
        columns={activityColumns}
        data={workflows}
        getRowId={(wf) => `${wf.workflowId}:${wf.runId}`}
        getRowClassName={getActivityRowClassName}
        isLoading={isLoading}
        ariaLabel="Recent workflow activity"
        onRowClick={(wf) =>
          onNavigate({
            to: '/workflows/$workflowId',
            workflowId: wf.workflowId,
          })
        }
        emptyTitle="No recent workflow runs"
      />
    </section>
  );
}

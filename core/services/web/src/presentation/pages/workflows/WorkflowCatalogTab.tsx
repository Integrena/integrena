import {
  type ApiProblem,
  Button,
  DataTable,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { ArrowRight, Layers } from 'lucide-react';
import React, { useMemo } from 'react';
import type { WorkflowCatalogItem } from '../../../domain';
import { ApiProblemBanner, mapOpsStatusTone, resolveWorkflowCategoryChip } from '../../shared';
import { formatCategoryLabel, formatTriggerKindLabel } from './workflow-helpers';

export interface WorkflowCatalogTabProps {
  readonly items: readonly WorkflowCatalogItem[];
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly onRetry: () => void;
  readonly onSelectWorkflowType: (workflowType: string) => void;
}

export function WorkflowCatalogTab({
  items,
  isLoading,
  problem,
  onRetry,
  onSelectWorkflowType,
}: WorkflowCatalogTabProps): React.JSX.Element {
  const columns = useMemo<ColumnDef<WorkflowCatalogItem>[]>(
    () => [
      {
        accessorKey: 'displayName',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow" />,
        cell: ({ row }) => {
          const chip = resolveWorkflowCategoryChip(row.original.category);
          return (
            <div className="flex max-w-lg items-center gap-3">
              <span
                className={`inline-flex h-6 min-w-11 shrink-0 items-center justify-center rounded-md border px-2 font-mono text-[0.6875rem] font-semibold ${chip.className}`}
              >
                {chip.code}
              </span>
              <div className="min-w-0 space-y-0.5">
                <div
                  title={row.original.workflowType}
                  className="truncate text-sm font-semibold text-brand-ink decoration-brand-ink/40 underline-offset-2 group-hover:underline"
                >
                  {row.original.displayName}
                </div>
                <p className="line-clamp-1 text-xs text-muted-foreground">
                  {row.original.description}
                </p>
              </div>
            </div>
          );
        },
      },
      {
        accessorKey: 'category',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Category" />,
        cell: ({ row }) => (
          <div className="space-y-0.5 whitespace-nowrap">
            <div className="text-sm font-medium text-foreground/85">
              {formatCategoryLabel(row.original.category)}
            </div>
            <div className="text-xs text-muted-foreground">
              {formatTriggerKindLabel(row.original.triggerKind)} ·{' '}
              <span className="font-mono">{row.original.taskQueue}</span>
            </div>
          </div>
        ),
      },
      {
        id: 'latestRun',
        header: 'Latest Run',
        cell: ({ row }) => {
          const item = row.original;
          if (!item.latestRunStatus) {
            return <span className="text-sm text-muted-foreground">No runs yet</span>;
          }
          return (
            <div className="flex items-center gap-2.5">
              <StatusBadge
                label={item.latestRunStatus}
                tone={mapOpsStatusTone(item.latestRunStatus)}
              />
              {item.latestRunStartedAtUtc ? (
                <span
                  title={`${formatLocalTimestamp(item.latestRunStartedAtUtc)} (${formatUtcTimestamp(item.latestRunStartedAtUtc)})`}
                  className="text-xs tabular-nums text-muted-foreground"
                >
                  {formatRelativeTime(item.latestRunStartedAtUtc)}
                </span>
              ) : null}
            </div>
          );
        },
      },
      {
        id: 'viewRuns',
        header: () => <span className="sr-only">View Runs</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-8 gap-1.5 text-xs text-muted-foreground hover:text-foreground"
            onClick={() => onSelectWorkflowType(row.original.workflowType)}
          >
            <span>View Runs</span>
            <ArrowRight aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
        ),
      },
    ],
    [onSelectWorkflowType],
  );

  return (
    <div className="space-y-4">
      <ApiProblemBanner problem={problem} onRetry={onRetry} />
      <DataTable
        variant="grid"
        density="comfortable"
        enableRowSelection
        columns={columns}
        data={items}
        getRowId={(item) => item.workflowType}
        isLoading={isLoading}
        ariaLabel="Registered workflows catalog"
        onRowClick={(item) => onSelectWorkflowType(item.workflowType)}
        emptyIcon={<Layers aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No workflows registered"
      />
    </div>
  );
}

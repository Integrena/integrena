import {
  type ApiProblem,
  Button,
  DataTable,
  DataTableColumnHeader,
  DataTableFacetedFilter,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { ArrowRight, Layers } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import type { WorkflowCatalogItem } from '../../../domain';
import { ApiProblemBanner, getCategoryBadgeClass, mapOpsStatusTone } from '../../shared';
import {
  collectWorkflowTagOptions,
  formatTriggerKindLabel,
  TRIGGER_FACET_OPTIONS,
  workflowHasTag,
} from './workflow-helpers';

export interface WorkflowCatalogTabProps {
  readonly items: readonly WorkflowCatalogItem[];
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly onRetry: () => void;
  readonly onSelectWorkflow: (item: WorkflowCatalogItem) => void;
}

export function WorkflowCatalogTab({
  items,
  isLoading,
  problem,
  onRetry,
  onSelectWorkflow,
}: WorkflowCatalogTabProps): React.JSX.Element {
  const [searchValue, setSearchValue] = useState<string>('');
  const [selectedTags, setSelectedTags] = useState<Set<string>>(() => new Set());
  const [selectedTriggers, setSelectedTriggers] = useState<Set<string>>(() => new Set());
  const [includeSystem, setIncludeSystem] = useState<boolean>(false);

  const systemCount = useMemo(() => items.filter((item) => item.isSystem).length, [items]);
  const visibleItems = useMemo(
    () => (includeSystem ? items : items.filter((item) => !item.isSystem)),
    [items, includeSystem],
  );
  const tagFacetOptions = useMemo(() => collectWorkflowTagOptions(visibleItems), [visibleItems]);

  const filteredItems = useMemo(() => {
    const q = searchValue.trim().toLowerCase();
    return visibleItems.filter((item) => {
      if (selectedTags.size > 0) {
        const matchesTag = Array.from(selectedTags).some((tag) => workflowHasTag(item.tags, tag));
        if (!matchesTag) return false;
      }
      if (selectedTriggers.size > 0 && !selectedTriggers.has(item.triggerKind)) {
        return false;
      }
      if (!q) return true;
      return (
        item.displayName.toLowerCase().includes(q) ||
        item.workflowType.toLowerCase().includes(q) ||
        item.description.toLowerCase().includes(q) ||
        item.tags.some((t) => t.toLowerCase().includes(q))
      );
    });
  }, [visibleItems, searchValue, selectedTags, selectedTriggers]);

  const hasActiveFilters =
    searchValue.trim().length > 0 || selectedTags.size > 0 || selectedTriggers.size > 0;

  const clearFilters = (): void => {
    setSearchValue('');
    setSelectedTags(new Set());
    setSelectedTriggers(new Set());
  };

  const columns = useMemo<ColumnDef<WorkflowCatalogItem>[]>(
    () => [
      {
        accessorKey: 'displayName',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Workflow" />,
        cell: ({ row }) => (
          <div className="min-w-0 max-w-lg space-y-0.5">
            <div className="flex items-center gap-2">
              <div
                title={row.original.workflowType}
                className="truncate text-sm font-semibold text-brand-ink decoration-brand-ink/40 underline-offset-2 group-hover:underline"
              >
                {row.original.displayName}
              </div>
              {row.original.isSystem ? (
                <span className="inline-flex shrink-0 items-center rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[0.625rem] font-medium uppercase leading-none text-muted-foreground">
                  System
                </span>
              ) : null}
            </div>
            <p className="line-clamp-1 text-xs text-muted-foreground">{row.original.description}</p>
          </div>
        ),
      },
      {
        accessorKey: 'tags',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Tags & Trigger" />,
        cell: ({ row }) => (
          <div className="space-y-1 whitespace-nowrap">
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
            ) : null}
            <div className="text-xs text-muted-foreground">
              {formatTriggerKindLabel(row.original.triggerKind)} ·{' '}
              <span className="font-mono">{row.original.taskQueue}</span>
              {row.original.activeScheduleCount > 0 ? (
                <>
                  {' '}
                  ·{' '}
                  {row.original.nextScheduledRunUtc ? (
                    <span
                      title={`${formatLocalTimestamp(row.original.nextScheduledRunUtc)} (${formatUtcTimestamp(row.original.nextScheduledRunUtc)})`}
                    >
                      Next {formatRelativeTime(row.original.nextScheduledRunUtc)}
                    </span>
                  ) : (
                    <span>
                      {row.original.activeScheduleCount}{' '}
                      {row.original.activeScheduleCount === 1 ? 'schedule' : 'schedules'}
                    </span>
                  )}
                </>
              ) : null}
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
        id: 'openWorkflow',
        header: () => <span className="sr-only">Open Workflow</span>,
        meta: { stopRowClick: true, cellClassName: 'text-right' },
        cell: ({ row }) => (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-8 gap-1.5 text-xs text-muted-foreground hover:text-foreground"
            onClick={() => onSelectWorkflow(row.original)}
          >
            <span>Open</span>
            <ArrowRight aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
        ),
      },
    ],
    [onSelectWorkflow],
  );

  return (
    <div className="space-y-4">
      <ApiProblemBanner problem={problem} onRetry={onRetry} />
      <DataTable
        variant="grid"
        density="comfortable"
        columns={columns}
        data={filteredItems}
        getRowId={(item) =>
          item.connectionEntityId ? `${item.workflowType}:${item.connectionEntityId}` : item.workflowType
        }
        isLoading={isLoading}
        ariaLabel="Deployed workflows"
        searchValue={searchValue}
        onSearchChange={setSearchValue}
        searchPlaceholder="Search workflows, tags, descriptions..."
        searchAriaLabel="Search workflows"
        hasActiveFilters={hasActiveFilters}
        onClearFilters={clearFilters}
        filterSlot={
          <div className="flex flex-wrap items-center gap-2">
            {tagFacetOptions.length > 0 ? (
              <DataTableFacetedFilter
                title="Tag"
                options={tagFacetOptions}
                selectedValues={selectedTags}
                onChange={(next) => setSelectedTags(new Set(next))}
              />
            ) : null}
            <DataTableFacetedFilter
              title="Trigger"
              options={TRIGGER_FACET_OPTIONS}
              selectedValues={selectedTriggers}
              onChange={(next) => setSelectedTriggers(new Set(next))}
            />
            {systemCount > 0 ? (
              <Button
                type="button"
                variant={includeSystem ? 'secondary' : 'outline'}
                size="sm"
                aria-pressed={includeSystem}
                className="h-8 gap-1.5 border-dashed px-2.5 text-xs font-normal"
                onClick={() => setIncludeSystem((prev) => !prev)}
              >
                <span>{`Include System (${systemCount})`}</span>
              </Button>
            ) : null}
          </div>
        }
        onRowClick={(item) => onSelectWorkflow(item)}
        emptyIcon={<Layers aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No workflows registered"
        noMatchesTitle="No workflows matched."
      />
    </div>
  );
}

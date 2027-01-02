import {
  computePaginationBounds,
  DATA_TABLE_GRID_CLASS,
  DATA_TABLE_GRID_WRAPPER_CLASS,
  DataTablePagination,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import { ChevronDown, ChevronRight, Clock, Folder, FolderOpen } from 'lucide-react';
import React, { Fragment, useEffect, useMemo, useRef, useState } from 'react';
import type { WorkflowCatalogItem } from '../../../domain';
import { getCategoryBadgeClass, mapOpsStatusTone, useViewportPageSize } from '../../shared';
import {
  type WorkflowCatalogDirectoryNode,
  type WorkflowCatalogTreeNode,
  workflowCatalogItemKey,
} from './workflow-catalog-tree';
import { formatTriggerKindLabel } from './workflow-helpers';
import { WorkflowCatalogFileRow } from './WorkflowCatalogTreeRow';

const CATALOG_PAGE_SIZE_OPTIONS = [10, 20, 50] as const;
const TH_CLASS = 'px-4 py-2.5 text-left align-middle';

export interface WorkflowCatalogTreeProps {
  readonly nodes: readonly WorkflowCatalogTreeNode[];
  readonly forceExpandAll: boolean;
  readonly filterKey?: string;
  readonly onSelectWorkflow: (item: WorkflowCatalogItem) => void;
}

function WorkflowDirectoryRows({
  node,
  expanded,
  onToggle,
  onSelectWorkflow,
}: {
  readonly node: WorkflowCatalogDirectoryNode;
  readonly expanded: boolean;
  readonly onToggle: () => void;
  readonly onSelectWorkflow: (item: WorkflowCatalogItem) => void;
}): React.JSX.Element {
  return (
    <Fragment>
      <tr
        onClick={onToggle}
        className="group cursor-pointer bg-muted/20 transition-colors hover:bg-muted/40"
      >
        <td className="px-4 py-3 align-middle">
          <button
            type="button"
            onClick={(e) => {
              e.stopPropagation();
              onToggle();
            }}
            aria-expanded={expanded}
            className="flex w-full min-w-0 cursor-pointer items-center gap-2 text-left focus-visible:rounded focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            {expanded ? (
              <ChevronDown aria-hidden="true" className="h-4 w-4 shrink-0 text-muted-foreground" />
            ) : (
              <ChevronRight aria-hidden="true" className="h-4 w-4 shrink-0 text-muted-foreground" />
            )}
            {expanded ? (
              <FolderOpen aria-hidden="true" className="h-4 w-4 shrink-0 text-brand-ink" />
            ) : (
              <Folder aria-hidden="true" className="h-4 w-4 shrink-0 text-brand-ink" />
            )}
            <span className="truncate text-sm font-semibold text-foreground">{node.label}</span>
            <span className="inline-flex shrink-0 items-center rounded border border-border bg-background px-1.5 py-0.5 text-[0.6875rem] font-medium text-muted-foreground">
              {`${node.children.length} connected`}
            </span>
            {node.totalWaitingCount > 0 ? (
              <span className="inline-flex shrink-0 items-center gap-1 rounded-full border border-status-warning-border bg-status-warning-bg px-2 py-0.5 text-[0.6875rem] font-medium text-status-warning-fg">
                <Clock aria-hidden="true" className="h-3 w-3" />
                <span>{`${node.totalWaitingCount} waiting`}</span>
              </span>
            ) : null}
          </button>
        </td>

        <td className="px-4 py-3 align-middle">
          {node.tags.length > 0 ? (
            <div className="flex flex-wrap items-center gap-1">
              {node.tags.map((tag) => (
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
        </td>

        <td className="px-4 py-3 align-middle">
          <div className="flex flex-wrap items-center gap-1">
            {node.triggerKinds.map((kind) => (
              <span
                key={kind}
                className="inline-flex items-center rounded border border-border bg-muted/40 px-1.5 py-0.5 text-xs font-medium text-foreground"
              >
                {formatTriggerKindLabel(kind)}
              </span>
            ))}
          </div>
        </td>

        <td className="px-4 py-3 align-middle">
          {!node.latestRunStatus ? (
            <span className="text-xs text-muted-foreground">No runs yet</span>
          ) : (
            <div
              title={
                node.latestRunStartedAtUtc
                  ? `${formatLocalTimestamp(node.latestRunStartedAtUtc)} (${formatUtcTimestamp(node.latestRunStartedAtUtc)})`
                  : undefined
              }
              className="space-y-0.5 whitespace-nowrap"
            >
              <div className="flex items-center gap-2">
                <StatusBadge
                  label={node.latestRunStatus}
                  tone={mapOpsStatusTone(node.latestRunStatus)}
                />
                {node.latestRunStartedAtUtc ? (
                  <span className="text-xs tabular-nums text-muted-foreground">
                    {formatRelativeTime(node.latestRunStartedAtUtc)}
                  </span>
                ) : null}
              </div>
              {node.latestRunStartedAtUtc ? (
                <div className="text-xs tabular-nums text-muted-foreground">
                  {formatLocalTimestamp(node.latestRunStartedAtUtc)}
                </div>
              ) : null}
            </div>
          )}
        </td>

        <td className="px-4 py-3 align-middle whitespace-nowrap">
          {node.nextScheduledRunUtc ? (
            <div
              title={`${formatLocalTimestamp(node.nextScheduledRunUtc)} (${formatUtcTimestamp(node.nextScheduledRunUtc)})`}
              className="space-y-0.5"
            >
              <div className="text-sm font-medium tabular-nums text-foreground/90">
                {formatRelativeTime(node.nextScheduledRunUtc)}
              </div>
              <div className="text-xs tabular-nums text-muted-foreground">
                {formatLocalTimestamp(node.nextScheduledRunUtc)}
              </div>
            </div>
          ) : node.activeScheduleCount > 0 ? (
            <span className="text-xs text-muted-foreground">
              {node.activeScheduleCount}{' '}
              {node.activeScheduleCount === 1 ? 'schedule' : 'schedules'}
            </span>
          ) : (
            <span className="text-xs text-muted-foreground">—</span>
          )}
        </td>
      </tr>

      {expanded
        ? node.children.map((child) => (
            <WorkflowCatalogFileRow
              key={workflowCatalogItemKey(child)}
              item={child}
              indented
              onSelectWorkflow={onSelectWorkflow}
            />
          ))
        : null}
    </Fragment>
  );
}

export function WorkflowCatalogTree({
  nodes,
  forceExpandAll,
  filterKey = '',
  onSelectWorkflow,
}: WorkflowCatalogTreeProps): React.JSX.Element {
  const tableWrapperRef = useRef<HTMLDivElement | null>(null);
  const autoPageSize = useViewportPageSize(tableWrapperRef);
  const [expandedGroups, setExpandedGroups] = useState<ReadonlySet<string>>(() => new Set());
  const [pageIndex, setPageIndex] = useState<number>(0);
  const [manualPageSize, setManualPageSize] = useState<number | null>(null);

  const pageSize = manualPageSize ?? autoPageSize;
  const pageSizeOptions = useMemo(
    () => Array.from(new Set([...CATALOG_PAGE_SIZE_OPTIONS, autoPageSize])).sort((a, b) => a - b),
    [autoPageSize],
  );

  useEffect(() => {
    setPageIndex(0);
  }, [filterKey]);

  const bounds = useMemo(
    () => computePaginationBounds(nodes.length, pageIndex, pageSize),
    [nodes.length, pageIndex, pageSize],
  );
  const pagedNodes = useMemo(() => {
    const start = bounds.clampedPageIndex * pageSize;
    return nodes.slice(start, start + pageSize);
  }, [nodes, bounds.clampedPageIndex, pageSize]);

  const toggleGroup = (groupKey: string): void => {
    setExpandedGroups((prev) => {
      const next = new Set(prev);
      if (next.has(groupKey)) next.delete(groupKey);
      else next.add(groupKey);
      return next;
    });
  };

  return (
    <div className="space-y-3">
      <div ref={tableWrapperRef} className={DATA_TABLE_GRID_WRAPPER_CLASS}>
        <div className="scrollbar-thin max-w-full overflow-x-auto">
          <table
            aria-label="Deployed workflows"
            className={`w-full min-w-[960px] table-fixed text-left text-sm ${DATA_TABLE_GRID_CLASS}`}
          >
            <colgroup>
              <col className="w-[34%]" />
              <col className="w-[12%]" />
              <col className="w-[14%]" />
              <col className="w-[22%]" />
              <col className="w-[18%]" />
            </colgroup>
            <thead>
              <tr className="text-[0.6875rem] font-bold uppercase tracking-wider text-foreground/85">
                <th scope="col" className={TH_CLASS}>Workflow</th>
                <th scope="col" className={TH_CLASS}>Tag</th>
                <th scope="col" className={TH_CLASS}>Trigger</th>
                <th scope="col" className={TH_CLASS}>Latest Run</th>
                <th scope="col" className={TH_CLASS}>Next Run</th>
              </tr>
            </thead>
            <tbody>
              {pagedNodes.map((node) =>
                node.kind === 'directory' ? (
                  <WorkflowDirectoryRows
                    key={node.id}
                    node={node}
                    expanded={forceExpandAll || expandedGroups.has(node.groupKey)}
                    onToggle={() => toggleGroup(node.groupKey)}
                    onSelectWorkflow={onSelectWorkflow}
                  />
                ) : (
                  <WorkflowCatalogFileRow
                    key={node.id}
                    item={node.item}
                    indented={false}
                    onSelectWorkflow={onSelectWorkflow}
                  />
                ),
              )}
            </tbody>
          </table>
        </div>
      </div>

      {nodes.length > 0 ? (
        <DataTablePagination
          totalItems={nodes.length}
          pageIndex={bounds.clampedPageIndex}
          pageSize={pageSize}
          pageSizeOptions={pageSizeOptions}
          onPageIndexChange={setPageIndex}
          onPageSizeChange={(nextSize) => {
            setManualPageSize(nextSize);
            setPageIndex(0);
          }}
        />
      ) : null}
    </div>
  );
}

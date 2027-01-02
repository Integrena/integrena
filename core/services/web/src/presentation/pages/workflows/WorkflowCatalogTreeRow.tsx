import {
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import { Clock, FileCode2 } from 'lucide-react';
import React from 'react';
import type { WorkflowCatalogItem } from '../../../domain';
import { getCategoryBadgeClass, mapOpsStatusTone } from '../../shared';
import { formatTriggerKindLabel } from './workflow-helpers';

export interface WorkflowCatalogFileRowProps {
  readonly item: WorkflowCatalogItem;
  readonly indented: boolean;
  readonly onSelectWorkflow: (item: WorkflowCatalogItem) => void;
}

const GROUP_PREFIX_SEPARATORS = [' · ', ' — ', ' - ', ': '] as const;

function resolveRowDisplayName(item: WorkflowCatalogItem, indented: boolean): string {
  const full = item.displayName;
  const groupLabel = item.flowGroupLabel?.trim();
  if (!indented || !groupLabel || !full.startsWith(groupLabel)) {
    return full;
  }
  const rest = full.slice(groupLabel.length);
  for (const sep of GROUP_PREFIX_SEPARATORS) {
    if (rest.startsWith(sep)) {
      const stripped = rest.slice(sep.length).trim();
      return stripped || full;
    }
  }
  return full;
}

export function WorkflowCatalogFileRow({
  item,
  indented,
  onSelectWorkflow,
}: WorkflowCatalogFileRowProps): React.JSX.Element {
  const waitingCount = item.waitingLinksCount ?? 0;
  const rowLabel = resolveRowDisplayName(item, indented);

  return (
    <tr
      tabIndex={0}
      onClick={() => onSelectWorkflow(item)}
      onKeyDown={(e) => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          onSelectWorkflow(item);
        }
      }}
      className={`group cursor-pointer transition-colors hover:bg-accent/35 focus-visible:bg-accent/40 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring ${
        indented ? 'bg-muted/10' : ''
      }`}
    >
      <td className={`py-3 pr-4 align-middle ${indented ? 'pl-10' : 'pl-4'}`}>
        <div
          className={`flex min-w-0 items-start gap-2.5 ${
            indented ? 'border-l-2 border-border/80 pl-3' : ''
          }`}
        >
          <FileCode2
            aria-hidden="true"
            className="mt-0.5 h-4 w-4 shrink-0 text-muted-foreground/80"
          />
          <div className="min-w-0 flex-1 space-y-0.5">
            <div className="flex min-w-0 items-center gap-1.5">
              {indented && (item.stepOrder ?? 0) > 0 ? (
                <span className="inline-flex shrink-0 items-center rounded bg-muted px-1.5 py-0.5 font-mono text-[0.625rem] font-semibold text-muted-foreground">
                  {`Step ${item.stepOrder}`}
                </span>
              ) : null}
              <span
                title={item.displayName}
                className="truncate text-sm font-semibold text-brand-ink decoration-brand-ink/40 underline-offset-2 group-hover:underline"
              >
                {rowLabel}
              </span>
              {item.isSystem ? (
                <span className="inline-flex shrink-0 items-center rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[0.625rem] font-medium uppercase leading-none text-muted-foreground">
                  System
                </span>
              ) : null}
              {waitingCount > 0 ? (
                <span className="inline-flex shrink-0 items-center gap-1 rounded-full border border-status-warning-border bg-status-warning-bg px-2 py-0.5 text-[0.6875rem] font-medium text-status-warning-fg">
                  <Clock aria-hidden="true" className="h-3 w-3" />
                  <span>{`${waitingCount} waiting`}</span>
                </span>
              ) : null}
            </div>
            {item.description ? (
              <p
                title={item.description}
                className="truncate text-xs leading-snug text-muted-foreground"
              >
                {item.description}
              </p>
            ) : null}
          </div>
        </div>
      </td>

      <td className="px-4 py-3 align-middle">
        {item.tags.length > 0 ? (
          <div className="flex flex-wrap items-center gap-1">
            {item.tags.map((tag) => (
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
          {item.triggerKinds.map((kind) => (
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
        {!item.latestRunStatus ? (
          <span className="text-xs text-muted-foreground">No runs yet</span>
        ) : (
          <div
            title={
              item.latestRunStartedAtUtc
                ? `${formatLocalTimestamp(item.latestRunStartedAtUtc)} (${formatUtcTimestamp(item.latestRunStartedAtUtc)})`
                : undefined
            }
            className="space-y-0.5 whitespace-nowrap"
          >
            <div className="flex items-center gap-2">
              <StatusBadge
                label={item.latestRunStatus}
                tone={mapOpsStatusTone(item.latestRunStatus)}
              />
              {item.latestRunStartedAtUtc ? (
                <span className="text-xs tabular-nums text-muted-foreground">
                  {formatRelativeTime(item.latestRunStartedAtUtc)}
                </span>
              ) : null}
            </div>
            {item.latestRunStartedAtUtc ? (
              <div className="text-xs tabular-nums text-muted-foreground">
                {formatLocalTimestamp(item.latestRunStartedAtUtc)}
              </div>
            ) : null}
          </div>
        )}
      </td>

      <td className="px-4 py-3 align-middle whitespace-nowrap">
        {item.nextScheduledRunUtc ? (
          <div
            title={`${formatLocalTimestamp(item.nextScheduledRunUtc)} (${formatUtcTimestamp(item.nextScheduledRunUtc)})`}
            className="space-y-0.5"
          >
            <div className="text-sm font-medium tabular-nums text-foreground/90">
              {formatRelativeTime(item.nextScheduledRunUtc)}
            </div>
            <div className="text-xs tabular-nums text-muted-foreground">
              {formatLocalTimestamp(item.nextScheduledRunUtc)}
            </div>
          </div>
        ) : item.activeScheduleCount > 0 ? (
          <span className="text-xs text-muted-foreground">
            {item.activeScheduleCount} {item.activeScheduleCount === 1 ? 'schedule' : 'schedules'}
          </span>
        ) : (
          <span className="text-xs text-muted-foreground">—</span>
        )}
      </td>
    </tr>
  );
}

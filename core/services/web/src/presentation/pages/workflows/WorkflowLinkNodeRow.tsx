import {
  Button,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import { ArrowUpRight, Clock } from 'lucide-react';
import React from 'react';
import { type WorkflowLinkNode, WorkflowLinkStatus } from '../../../domain';
import { type CockpitNavigateFn, mapOpsStatusTone } from '../../shared';

export interface WorkflowLinkNodeRowProps {
  readonly link: WorkflowLinkNode;
  readonly onNavigate: CockpitNavigateFn;
  readonly asTreeItem?: boolean;
  readonly ariaLevel?: number;
}

export function formatWorkflowLinkDisplayName(
  displayName: string | null | undefined,
  rawType: string | null | undefined,
): string {
  const cleanDisplay = displayName?.trim();
  if (cleanDisplay) {
    const parts = cleanDisplay.split(' · ');
    return parts.length > 1 ? parts[parts.length - 1]!.trim() : cleanDisplay;
  }
  const cleanRaw = rawType?.trim() ?? '';
  if (!cleanRaw) return 'Linked workflow';
  const stripped = cleanRaw.includes('.') ? cleanRaw.split('.').pop()! : cleanRaw;
  return stripped
    .replace(/(Workflow|Stream)$/, '')
    .replace(/([a-z0-9])([A-Z])/g, '$1 $2')
    .replace(/_/g, ' ')
    .trim();
}

function formatLinkHeadline(link: WorkflowLinkNode): string {
  if (link.status === WorkflowLinkStatus.WAITING) {
    return link.waitingOnLabel ? `Waiting on ${link.waitingOnLabel}` : 'Waiting for async response';
  }
  return formatWorkflowLinkDisplayName(
    link.childDisplayName ?? link.parentDisplayName,
    link.childWorkflowType ?? link.parentWorkflowType,
  );
}

export function WorkflowLinkNodeRow({
  link,
  onNavigate,
  asTreeItem = false,
  ariaLevel,
}: WorkflowLinkNodeRowProps): React.JSX.Element {
  const childWorkflowId = link.childWorkflowId;
  return (
    <div
      role={asTreeItem ? 'treeitem' : undefined}
      aria-level={asTreeItem ? ariaLevel : undefined}
      className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-border/60 bg-background px-2.5 py-2"
    >
      <div className="min-w-0 space-y-0.5">
        <div className="flex flex-wrap items-center gap-2">
          {link.itemLabel ? (
            <span className="font-mono font-semibold text-foreground">{link.itemLabel}</span>
          ) : null}
          <span className="truncate text-muted-foreground">{formatLinkHeadline(link)}</span>
          {link.childTriggerLabel ? (
            <span className="rounded bg-muted px-1.5 py-0.5 text-[0.6875rem] font-medium text-muted-foreground">
              {link.childTriggerLabel}
            </span>
          ) : null}
        </div>
        <div className="flex flex-wrap items-center gap-2 text-[0.6875rem] text-muted-foreground">
          <span className="font-mono">{link.correlationKey}</span>
          {link.status === WorkflowLinkStatus.WAITING && link.expiresAtUtc ? (
            <span
              className="inline-flex items-center gap-1 text-status-warning-fg"
              title={`${formatLocalTimestamp(link.expiresAtUtc)} (${formatUtcTimestamp(link.expiresAtUtc)})`}
            >
              <Clock aria-hidden="true" className="h-3 w-3" />
              <span>{`Expires ${formatRelativeTime(link.expiresAtUtc)}`}</span>
            </span>
          ) : null}
        </div>
      </div>

      <div className="flex items-center gap-2">
        <StatusBadge label={link.status} tone={mapOpsStatusTone(link.status)} />
        {childWorkflowId ? (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="h-7 gap-1 text-xs"
            onClick={() =>
              onNavigate({
                to: '/workflows/$workflowId',
                workflowId: childWorkflowId,
              })
            }
          >
            <span>Open Run</span>
            <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
        ) : null}
      </div>
    </div>
  );
}

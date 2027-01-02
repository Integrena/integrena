import { Button, CopyableIdPill } from '@integrena/ui';
import { ArrowLeft, ArrowUpRight, GitBranch } from 'lucide-react';
import React from 'react';
import type { WorkflowLinkNode } from '../../../domain';
import { buildWorkflowDefinitionTarget, type CockpitNavigateFn } from '../../shared';
import { formatWorkflowLinkDisplayName } from './WorkflowLinkNodeRow';

export interface WorkflowRunTraceBarProps {
  readonly workflowType: string;
  readonly workflowId: string;
  readonly traceId: string | null | undefined;
  readonly correlationId: string | null | undefined;
  readonly parentLink?: WorkflowLinkNode | null;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowRunTraceBar({
  workflowType,
  workflowId,
  traceId,
  correlationId,
  parentLink = null,
  onNavigate,
}: WorkflowRunTraceBarProps): React.JSX.Element {
  const cleanTrace = traceId?.trim() || null;
  const cleanCorr = correlationId?.trim() || null;
  const showCorrelation = Boolean(cleanCorr && cleanCorr !== cleanTrace);

  return (
    <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-1.5 text-xs">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5">
        {parentLink ? (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="-ml-2 h-6 gap-1 px-2 text-xs font-medium text-brand-ink"
            onClick={() =>
              onNavigate({
                to: '/workflows/$workflowId',
                workflowId: parentLink.parentWorkflowId,
              })
            }
          >
            <ArrowLeft aria-hidden="true" className="h-3 w-3" />
            <span>
              {`Parent: ${formatWorkflowLinkDisplayName(
                parentLink.parentDisplayName,
                parentLink.parentWorkflowType,
              )}`}
            </span>
          </Button>
        ) : null}
        {cleanTrace ? (
          <div className="flex items-center gap-1.5">
            <span className="font-medium text-muted-foreground">Trace ID</span>
            <CopyableIdPill value={cleanTrace} truncateLength={28} />
          </div>
        ) : null}
        {showCorrelation && cleanCorr ? (
          <div className="flex items-center gap-1.5">
            <span className="font-medium text-muted-foreground">Correlation ID</span>
            <CopyableIdPill value={cleanCorr} truncateLength={24} />
          </div>
        ) : null}
      </div>

      <div className="flex flex-wrap items-center gap-1">
        {cleanTrace ? (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="h-6 gap-1 px-2 text-xs text-muted-foreground hover:text-foreground"
            onClick={() => onNavigate({ to: '/lineage', q: cleanTrace })}
          >
            <GitBranch aria-hidden="true" className="h-3 w-3" />
            <span>Open Full Pipeline</span>
          </Button>
        ) : null}
        <Button
          type="button"
          variant="ghost"
          size="xs"
          className="h-6 gap-1 px-2 text-xs text-muted-foreground hover:text-foreground"
          onClick={() => onNavigate(buildWorkflowDefinitionTarget(workflowType, workflowId))}
        >
          <span>Open Workflow</span>
          <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
        </Button>
      </div>
    </div>
  );
}

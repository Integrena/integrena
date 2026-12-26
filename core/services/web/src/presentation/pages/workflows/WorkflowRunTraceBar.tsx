import { Button, CopyableIdPill } from '@integrena/ui';
import { ArrowUpRight, GitBranch } from 'lucide-react';
import React from 'react';
import { buildWorkflowDefinitionTarget, type CockpitNavigateFn } from '../../shared';

export interface WorkflowRunTraceBarProps {
  readonly workflowType: string;
  readonly workflowId: string;
  readonly traceId: string | null | undefined;
  readonly correlationId: string | null | undefined;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowRunTraceBar({
  workflowType,
  workflowId,
  traceId,
  correlationId,
  onNavigate,
}: WorkflowRunTraceBarProps): React.JSX.Element {
  const cleanTrace = traceId?.trim() || null;
  const cleanCorr = correlationId?.trim() || null;
  const showCorrelation = Boolean(cleanCorr && cleanCorr !== cleanTrace);

  return (
    <div className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-border bg-muted/30 px-4 py-2.5 text-xs">
      <div className="flex flex-wrap items-center gap-3">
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

      <div className="flex flex-wrap items-center gap-2">
        {cleanTrace ? (
          <Button
            type="button"
            variant="ghost"
            size="xs"
            className="gap-1 text-xs"
            onClick={() => onNavigate({ to: '/lineage', q: cleanTrace })}
          >
            <GitBranch aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Open Full Pipeline</span>
          </Button>
        ) : null}
        <Button
          type="button"
          variant="ghost"
          size="xs"
          className="gap-1 text-xs"
          onClick={() => onNavigate(buildWorkflowDefinitionTarget(workflowType, workflowId))}
        >
          <span>Open Workflow</span>
          <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
        </Button>
      </div>
    </div>
  );
}

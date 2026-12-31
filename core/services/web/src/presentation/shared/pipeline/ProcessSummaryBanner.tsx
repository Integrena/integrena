import { Badge, cn } from '@integrena/ui';
import { AlertTriangle, CheckCircle2, Clock, XCircle } from 'lucide-react';
import React from 'react';
import {
  PipelineStageId,
  PipelineStageOutcomeKind,
  type PipelineStageOutcomeKindValue,
  type WorkflowRunPipelineSummary,
} from '../../../domain';
import { formatInteger } from '../status-mapping';
import { formatDurationCompact } from './PipelineSharedBlocks';

export interface ProcessSummaryBannerProps {
  readonly summary: WorkflowRunPipelineSummary;
  readonly executionDurationMs?: number | null;
}

function resolveOverallOutcome(
  summary: WorkflowRunPipelineSummary,
): PipelineStageOutcomeKindValue {
  if (summary.stages.some((s) => s.outcome === PipelineStageOutcomeKind.FAILED)) {
    return PipelineStageOutcomeKind.FAILED;
  }
  if (summary.stages.some((s) => s.outcome === PipelineStageOutcomeKind.RUNNING)) {
    return PipelineStageOutcomeKind.RUNNING;
  }
  if (summary.stages.some((s) => s.outcome === PipelineStageOutcomeKind.PARTIAL)) {
    return PipelineStageOutcomeKind.PARTIAL;
  }
  const processStage = summary.stages.find((s) => s.stageId === PipelineStageId.WORKFLOW);
  return processStage?.outcome ?? PipelineStageOutcomeKind.DATA_PROCESSED;
}

function OutcomeIcon({ outcome }: { readonly outcome: PipelineStageOutcomeKindValue }): React.JSX.Element {
  switch (outcome) {
    case PipelineStageOutcomeKind.FAILED:
      return <XCircle aria-hidden="true" className="h-4 w-4 shrink-0 text-destructive" />;
    case PipelineStageOutcomeKind.PARTIAL:
      return (
        <AlertTriangle aria-hidden="true" className="h-4 w-4 shrink-0 text-status-warning-fg" />
      );
    case PipelineStageOutcomeKind.RUNNING:
      return <Clock aria-hidden="true" className="h-4 w-4 shrink-0 text-status-warning-fg" />;
    default:
      return (
        <CheckCircle2
          aria-hidden="true"
          className="h-4 w-4 shrink-0 text-emerald-700 dark:text-emerald-400"
        />
      );
  }
}

export function ProcessSummaryBanner({
  summary,
  executionDurationMs,
}: ProcessSummaryBannerProps): React.JSX.Element {
  const outcome = resolveOverallOutcome(summary);
  const borderTone =
    outcome === PipelineStageOutcomeKind.FAILED
      ? 'border-destructive/40 bg-destructive/5'
      : outcome === PipelineStageOutcomeKind.PARTIAL
        ? 'border-status-warning-fg/40 bg-status-warning-bg/30'
        : 'border-border bg-card';

  return (
    <section
      aria-label="Run outcome summary"
      className={cn(
        'flex flex-wrap items-center justify-between gap-3 rounded-lg border px-4 py-2.5 shadow-2xs',
        borderTone,
      )}
    >
      <div className="flex min-w-0 items-center gap-2.5">
        <OutcomeIcon outcome={outcome} />
        <p className="text-sm font-medium leading-snug text-foreground">{summary.headline}</p>
      </div>
      <div className="flex shrink-0 items-center gap-2">
        {summary.recordsQuarantined > 0 ? (
          <Badge variant="outline" className="border-destructive/40 font-mono text-xs text-destructive">
            {`${formatInteger(summary.recordsQuarantined)} quarantined`}
          </Badge>
        ) : null}
        {executionDurationMs !== null && executionDurationMs !== undefined ? (
          <span className="font-mono text-xs tabular-nums text-muted-foreground">
            {formatDurationCompact(executionDurationMs)}
          </span>
        ) : null}
      </div>
    </section>
  );
}

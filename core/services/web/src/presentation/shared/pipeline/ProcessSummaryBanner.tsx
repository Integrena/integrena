import { cn } from '@integrena/ui';
import { AlertTriangle, CheckCircle2, Clock, XCircle } from 'lucide-react';
import React from 'react';
import {
  PipelineStageId,
  PipelineStageOutcomeKind,
  type PipelineStageOutcomeKindValue,
  WorkflowPipelineStages,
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
      return <XCircle aria-hidden="true" className="mt-0.5 h-5 w-5 shrink-0 text-destructive" />;
    case PipelineStageOutcomeKind.PARTIAL:
      return (
        <AlertTriangle aria-hidden="true" className="mt-0.5 h-5 w-5 shrink-0 text-status-warning-fg" />
      );
    case PipelineStageOutcomeKind.RUNNING:
      return <Clock aria-hidden="true" className="mt-0.5 h-5 w-5 shrink-0 text-status-warning-fg" />;
    default:
      return (
        <CheckCircle2
          aria-hidden="true"
          className="mt-0.5 h-5 w-5 shrink-0 text-emerald-700 dark:text-emerald-400"
        />
      );
  }
}

export function ProcessSummaryBanner({
  summary,
  executionDurationMs,
}: ProcessSummaryBannerProps): React.JSX.Element {
  const outcome = resolveOverallOutcome(summary);
  const showInbound = summary.stagesShape !== WorkflowPipelineStages.PROCESS_OUTBOUND;
  const showOutbound = summary.stagesShape !== WorkflowPipelineStages.INBOUND_PROCESS;

  const metrics: { readonly label: string; readonly value: string; readonly tone?: string }[] = [
    ...(showInbound ? [{ label: 'Fetched', value: formatInteger(summary.recordsFetched) }] : []),
    { label: 'Processed', value: formatInteger(summary.recordsProcessed) },
    {
      label: 'Quarantined',
      value: formatInteger(summary.recordsQuarantined),
      tone: summary.recordsQuarantined > 0 ? 'text-destructive' : undefined,
    },
    ...(showOutbound ? [{ label: 'Delivered', value: formatInteger(summary.recordsDelivered) }] : []),
    ...(executionDurationMs !== null && executionDurationMs !== undefined
      ? [{ label: 'Duration', value: formatDurationCompact(executionDurationMs) }]
      : []),
  ];

  const borderTone =
    outcome === PipelineStageOutcomeKind.FAILED
      ? 'border-destructive/40 bg-destructive/5'
      : outcome === PipelineStageOutcomeKind.PARTIAL
        ? 'border-status-warning-fg/40 bg-status-warning-bg/30'
        : 'border-border bg-card';

  return (
    <section
      aria-label="Run outcome summary"
      className={cn('rounded-lg border p-4 shadow-2xs', borderTone)}
    >
      <div className="flex items-start gap-3">
        <OutcomeIcon outcome={outcome} />
        <div className="min-w-0 flex-1 space-y-3">
          <p className="text-sm font-medium leading-snug text-foreground">{summary.headline}</p>
          <dl className="flex flex-wrap gap-x-6 gap-y-2 border-t border-border/60 pt-3">
            {metrics.map((metric) => (
              <div key={metric.label} className="min-w-[72px]">
                <dt className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">
                  {metric.label}
                </dt>
                <dd
                  className={cn(
                    'mt-0.5 font-mono text-sm font-semibold tabular-nums text-foreground',
                    metric.tone,
                  )}
                >
                  {metric.value}
                </dd>
              </div>
            ))}
          </dl>
        </div>
      </div>
    </section>
  );
}

import {
  Alert,
  AlertDescription,
  AlertTitle,
  Badge,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  FormSection,
  StatusBadge,
} from '@integrena/ui';
import { AlertTriangle, CheckCircle2, Clock, XCircle } from 'lucide-react';
import React from 'react';
import { type WorkflowExecutionDetail, WorkflowExecutionStatus } from '../../../domain';
import { mapOpsStatusTone } from '../status-mapping';
import { formatDurationCompact } from './PipelineSharedBlocks';

export function renderWorkflowStepMarker(status: string): React.JSX.Element {
  if (status === WorkflowExecutionStatus.COMPLETED || status === 'STARTED') {
    return (
      <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full border border-status-healthy-border bg-status-healthy-bg text-status-healthy-fg">
        <CheckCircle2 aria-hidden="true" className="h-3.5 w-3.5" />
      </span>
    );
  }
  if (
    status === WorkflowExecutionStatus.FAILED ||
    status === WorkflowExecutionStatus.TIMED_OUT ||
    status === WorkflowExecutionStatus.CANCELED ||
    status === WorkflowExecutionStatus.TERMINATED
  ) {
    return (
      <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full border border-status-critical-border bg-status-critical-bg text-status-critical-fg">
        <XCircle aria-hidden="true" className="h-3.5 w-3.5" />
      </span>
    );
  }
  return (
    <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-full border border-status-warning-border bg-status-warning-bg text-status-warning-fg">
      <Clock aria-hidden="true" className="h-3.5 w-3.5" />
    </span>
  );
}

export interface WorkflowExecutionTimelineSectionProps {
  readonly workflowDetail: WorkflowExecutionDetail | null | undefined;
}

export function WorkflowExecutionTimelineSection({
  workflowDetail,
}: WorkflowExecutionTimelineSectionProps): React.JSX.Element {
  const steps = workflowDetail?.steps ?? [];

  return (
    <>
      {workflowDetail?.historyTruncated ? (
        <Alert>
          <AlertTriangle aria-hidden="true" className="h-4 w-4" />
          <AlertTitle>Bounded History Window</AlertTitle>
          <AlertDescription>
            Showing {steps.length} steps from {workflowDetail.totalHistoryLength} events.
          </AlertDescription>
        </Alert>
      ) : null}

      {steps.length > 0 ? (
        <FormSection title={`Execution Timeline (${steps.length})`}>
          <ol className="relative space-y-0">
            {steps.map((step, index) => {
              const isLast = index === steps.length - 1;
              return (
                <li
                  key={`${step.eventId}-${step.name}-${step.status}`}
                  className="relative flex gap-3 pb-4 last:pb-0"
                >
                  {!isLast ? (
                    <span
                      aria-hidden="true"
                      className="absolute bottom-0 left-3 top-6 w-px bg-border"
                    />
                  ) : null}
                  <div className="relative z-10 mt-0.5">
                    {renderWorkflowStepMarker(step.status)}
                  </div>
                  <div className="min-w-0 flex-1 rounded-lg border border-border/80 bg-card p-3">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="font-mono text-xs font-semibold text-foreground">
                          {step.name}
                        </span>
                        <Badge variant="outline" className="text-xs">
                          {step.stepKind}
                        </Badge>
                        <StatusBadge
                          label={step.status}
                          tone={mapOpsStatusTone(step.status)}
                        />
                        {step.attempt > 1 ? (
                          <Badge variant="outline" className="text-xs">
                            Attempt #{step.attempt}
                          </Badge>
                        ) : null}
                      </div>
                      {step.durationMs !== null ? (
                        <span className="font-mono text-xs tabular-nums text-muted-foreground">
                          {formatDurationCompact(step.durationMs)}
                        </span>
                      ) : null}
                    </div>

                    {step.timestampUtc ? (
                      <p
                        title={formatUtcTimestamp(step.timestampUtc)}
                        className="mt-1 font-mono text-xs tabular-nums text-muted-foreground"
                      >
                        {formatLocalTimestamp(step.timestampUtc)} (
                        {formatRelativeTime(step.timestampUtc)}) · Event #{step.eventId}
                      </p>
                    ) : null}

                    {step.errorMessage ? (
                      <p className="mt-2 rounded-md border border-status-critical-border bg-status-critical-bg px-2.5 py-1.5 font-mono text-xs text-status-critical-fg">
                        {step.errorMessage}
                      </p>
                    ) : null}
                  </div>
                </li>
              );
            })}
          </ol>
        </FormSection>
      ) : null}
    </>
  );
}

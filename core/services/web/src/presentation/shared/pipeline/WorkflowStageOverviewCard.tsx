import {
  Button,
  CopyableIdPill,
  formatLocalTimestamp,
  formatUtcTimestamp,
  FormSection,
  StatusBadge,
} from '@integrena/ui';
import { ArrowUpRight } from 'lucide-react';
import React from 'react';
import { type WorkflowExecutionDetail, WorkflowExecutionStatus } from '../../../domain';
import type { CockpitNavigateFn } from '../navigation';
import { ReadOnlyFieldGrid } from '../ReadOnlyFieldGrid';
import { formatInteger, mapOpsStatusTone } from '../status-mapping';
import { formatDurationCompact } from './PipelineSharedBlocks';
import { renderWorkflowStepMarker } from './WorkflowExecutionTimelineSection';

export interface WorkflowStageOverviewCardProps {
  readonly effectiveWorkflowId: string | null;
  readonly workflowDetail: WorkflowExecutionDetail | null | undefined;
  readonly isLoadingWorkflow: boolean;
  readonly showOpenBatchButton: boolean;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowStageOverviewCard({
  effectiveWorkflowId,
  workflowDetail,
  isLoadingWorkflow,
  showOpenBatchButton,
  onNavigate,
}: WorkflowStageOverviewCardProps): React.JSX.Element {
  const summary = workflowDetail?.summary ?? null;
  const steps = workflowDetail?.steps ?? [];

  return (
    <>
      {summary ? (
        <div
          className={`flex flex-wrap items-center justify-between gap-3 rounded-lg border px-4 py-3 ${
            summary.status === WorkflowExecutionStatus.COMPLETED
              ? 'border-status-healthy-border bg-status-healthy-bg/60'
              : summary.status === WorkflowExecutionStatus.FAILED ||
                  summary.status === WorkflowExecutionStatus.TERMINATED ||
                  summary.status === WorkflowExecutionStatus.TIMED_OUT
                ? 'border-status-critical-border bg-status-critical-bg/60'
                : 'border-status-warning-border bg-status-warning-bg/60'
          }`}
        >
          <div className="flex items-center gap-2.5">
            {renderWorkflowStepMarker(summary.status)}
            <div>
              <p className="text-sm font-semibold text-foreground">
                {summary.displayName ?? summary.workflowType}
              </p>
              <p className="text-xs text-muted-foreground">
                Status: {summary.status} · Duration:{' '}
                {formatDurationCompact(summary.executionDurationMs)} · {steps.length} timeline step
                {steps.length === 1 ? '' : 's'}
              </p>
            </div>
          </div>

          {showOpenBatchButton && effectiveWorkflowId ? (
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="gap-1.5 bg-background"
              onClick={() =>
                onNavigate({
                  to: '/workflows/$workflowId',
                  workflowId: effectiveWorkflowId,
                })
              }
            >
              <span>Open Run</span>
              <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          ) : null}
        </div>
      ) : null}

      <FormSection
        title="Workflow Execution Overview"
        actions={
          showOpenBatchButton && effectiveWorkflowId && !summary ? (
            <Button
              type="button"
              variant="outline"
              size="xs"
              className="gap-1"
              onClick={() =>
                onNavigate({
                  to: '/workflows/$workflowId',
                  workflowId: effectiveWorkflowId,
                })
              }
            >
              <span>Open Run</span>
              <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          ) : undefined
        }
      >
        {summary ? (
          <ReadOnlyFieldGrid
            items={[
              {
                key: 'workflowType',
                label: 'Workflow Type',
                value: (
                  <span className="font-mono text-xs font-medium">{summary.workflowType}</span>
                ),
              },
              {
                key: 'workflowId',
                label: 'Workflow ID',
                value: <CopyableIdPill value={summary.workflowId} truncateLength={34} />,
              },
              {
                key: 'runId',
                label: 'Run ID',
                value: <CopyableIdPill value={summary.runId} truncateLength={26} />,
              },
              ...(workflowDetail?.traceId
                ? [
                    {
                      key: 'traceId',
                      label: 'Trace ID',
                      value: (
                        <CopyableIdPill value={workflowDetail.traceId} truncateLength={28} />
                      ),
                    },
                  ]
                : []),
              ...(workflowDetail?.correlationId &&
              workflowDetail.correlationId !== summary.workflowId
                ? [
                    {
                      key: 'correlationId',
                      label: 'External Correlation ID',
                      value: (
                        <CopyableIdPill
                          value={workflowDetail.correlationId}
                          truncateLength={28}
                        />
                      ),
                    },
                  ]
                : []),
              {
                key: 'status',
                label: 'Status',
                value: (
                  <StatusBadge label={summary.status} tone={mapOpsStatusTone(summary.status)} />
                ),
              },
              {
                key: 'taskQueue',
                label: 'Task Queue',
                value: <span className="font-mono text-xs">{summary.taskQueue}</span>,
              },
              {
                key: 'duration',
                label: 'Duration',
                value: (
                  <span className="font-mono text-xs tabular-nums">
                    {formatDurationCompact(summary.executionDurationMs)}
                  </span>
                ),
              },
              {
                key: 'started',
                label: 'Started At',
                value: summary.startTimeUtc ? (
                  <span
                    title={formatUtcTimestamp(summary.startTimeUtc)}
                    className="font-mono text-xs tabular-nums"
                  >
                    {formatLocalTimestamp(summary.startTimeUtc)}
                  </span>
                ) : (
                  <span className="text-xs text-muted-foreground">—</span>
                ),
              },
              {
                key: 'completed',
                label: 'Completed At',
                value: summary.closeTimeUtc ? (
                  <span
                    title={formatUtcTimestamp(summary.closeTimeUtc)}
                    className="font-mono text-xs tabular-nums"
                  >
                    {formatLocalTimestamp(summary.closeTimeUtc)}
                  </span>
                ) : (
                  <span className="text-xs text-muted-foreground">—</span>
                ),
              },
              {
                key: 'events',
                label: 'History Events',
                value: (
                  <span className="font-mono text-xs tabular-nums">
                    {formatInteger(workflowDetail?.totalHistoryLength ?? summary.historyLength)}
                  </span>
                ),
              },
            ]}
          />
        ) : effectiveWorkflowId ? (
          <ReadOnlyFieldGrid
            items={[
              {
                key: 'workflowId',
                label: 'Workflow ID',
                value: <CopyableIdPill value={effectiveWorkflowId} truncateLength={36} />,
              },
              {
                key: 'status',
                label: 'Execution Status',
                value: isLoadingWorkflow ? (
                  <span className="text-xs text-muted-foreground">Loading Temporal execution…</span>
                ) : (
                  <span className="text-xs text-muted-foreground">
                    Click “Open Run” to inspect the Temporal run
                  </span>
                ),
              },
            ]}
          />
        ) : (
          <p className="text-xs text-muted-foreground">
            No Temporal workflow execution is linked to this record.
          </p>
        )}
      </FormSection>
    </>
  );
}

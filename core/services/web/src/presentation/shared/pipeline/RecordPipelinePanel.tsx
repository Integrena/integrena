import React, { useId, useMemo, useState } from 'react';
import {
  type DataRecordRawEventLineage,
  type LineageBatchSummary,
  type LineageDeliverySummary,
  type LineageTraceItem,
  PipelineStageId,
  type WorkflowExecutionDetail,
  type WorkflowStageSummary,
} from '../../../domain';
import type { CockpitNavigateFn } from '../navigation';
import { InboundStageView } from './InboundStageView';
import { OutboundStageView } from './OutboundStageView';
import {
  buildPipelineSteps,
  mapOutcomeToStepState,
  pickInitialStep,
  type PipelineStepId,
  resolveInboundState,
  resolveOutboundState,
  resolveWorkflowState,
  visibleStepIdsForShape,
} from './pipeline-step-resolver';
import { PipelineProgressStepper } from './PipelineSharedBlocks';
import { ProcessSummaryBanner } from './ProcessSummaryBanner';
import { WorkflowStageView } from './WorkflowStageView';

export type { PipelineStepId } from './pipeline-step-resolver';

export interface RecordPipelinePanelProps {
  readonly rawEvent?: DataRecordRawEventLineage | null;
  readonly workflowId?: string | null;
  readonly workflowDetail?: WorkflowExecutionDetail | null;
  readonly isLoadingWorkflow?: boolean;
  readonly batches?: readonly LineageBatchSummary[];
  readonly traces?: readonly LineageTraceItem[];
  readonly deliveries: readonly LineageDeliverySummary[];
  readonly recordFocusId?: string | null;
  readonly recordFocusExternalId?: string | null;
  readonly fallbackSourceSystem?: string | null;
  readonly fallbackReceivedAtUtc?: string | null;
  readonly showOpenBatchButton?: boolean;
  readonly canReplay?: boolean;
  readonly onReplayDelivery?: (delivery: LineageDeliverySummary) => void;
  readonly onNavigate: CockpitNavigateFn;
  readonly initialStep?: PipelineStepId;
}

export function RecordPipelinePanel({
  rawEvent,
  workflowId,
  workflowDetail,
  isLoadingWorkflow = false,
  batches = [],
  traces = [],
  deliveries,
  recordFocusId,
  recordFocusExternalId,
  fallbackSourceSystem,
  fallbackReceivedAtUtc,
  showOpenBatchButton = false,
  canReplay = false,
  onReplayDelivery,
  onNavigate,
  initialStep,
}: RecordPipelinePanelProps): React.JSX.Element {
  const panelIdPrefix = useId();
  const scopeKey = `${workflowId ?? ''}:${recordFocusId ?? ''}`;
  const pipelineSummary = workflowDetail?.pipelineSummary ?? null;
  const stageById = useMemo(() => {
    const map = new Map<string, WorkflowStageSummary>();
    for (const st of pipelineSummary?.stages ?? []) {
      map.set(st.stageId, st);
    }
    return map;
  }, [pipelineSummary]);

  const inboundStageSummary = stageById.get(PipelineStageId.INBOUND) ?? null;
  const processStageSummary = stageById.get(PipelineStageId.WORKFLOW) ?? null;
  const outboundStageSummary = stageById.get(PipelineStageId.OUTBOUND) ?? null;

  const visibleStepIds = useMemo(
    () => visibleStepIdsForShape(pipelineSummary?.stagesShape),
    [pipelineSummary?.stagesShape],
  );

  const inboundState = inboundStageSummary
    ? mapOutcomeToStepState(inboundStageSummary.outcome)
    : resolveInboundState(rawEvent, fallbackSourceSystem);
  const workflowState = processStageSummary
    ? mapOutcomeToStepState(processStageSummary.outcome)
    : resolveWorkflowState(workflowDetail, workflowId, isLoadingWorkflow);
  const outboundState = outboundStageSummary
    ? mapOutcomeToStepState(outboundStageSummary.outcome)
    : resolveOutboundState(deliveries);

  const defaultStep = pickInitialStep(
    rawEvent,
    inboundState,
    workflowState,
    outboundState,
    deliveries,
    initialStep,
  );
  const [selected, setSelected] = useState<{
    readonly scopeKey: string;
    readonly step: PipelineStepId;
  } | null>(null);
  const activeStep = selected?.scopeKey === scopeKey ? selected.step : defaultStep;

  const effectiveActiveStep: PipelineStepId = visibleStepIds.includes(activeStep)
    ? activeStep
    : visibleStepIds.includes(PipelineStageId.INBOUND)
      ? PipelineStageId.INBOUND
      : (visibleStepIds[0] ?? PipelineStageId.WORKFLOW);

  const steps = useMemo(
    () =>
      buildPipelineSteps({
        visibleStepIds,
        rawEvent,
        workflowId,
        workflowDetail,
        deliveries,
        fallbackSourceSystem,
        inboundStageSummary,
        processStageSummary,
        outboundStageSummary,
        inboundState,
        workflowState,
        outboundState,
      }),
    [
      deliveries,
      fallbackSourceSystem,
      inboundStageSummary,
      inboundState,
      outboundStageSummary,
      outboundState,
      processStageSummary,
      rawEvent,
      visibleStepIds,
      workflowDetail,
      workflowId,
      workflowState,
    ],
  );

  return (
    <div className="space-y-6">
      <PipelineProgressStepper
        idPrefix={panelIdPrefix}
        steps={steps}
        activeStepId={effectiveActiveStep}
        onSelectStep={(step) => setSelected({ scopeKey, step })}
      />

      <div
        id={`${panelIdPrefix}-panel`}
        role="tabpanel"
        aria-labelledby={`${panelIdPrefix}-tab-${effectiveActiveStep}`}
        className="outline-none"
      >
        {effectiveActiveStep === PipelineStageId.INBOUND ? (
          <InboundStageView
            rawEvent={rawEvent}
            stageSummary={inboundStageSummary}
            recordFocusId={recordFocusId}
            recordFocusExternalId={recordFocusExternalId}
            fallbackSourceSystem={fallbackSourceSystem}
            fallbackReceivedAtUtc={fallbackReceivedAtUtc}
          />
        ) : null}

        {effectiveActiveStep === PipelineStageId.WORKFLOW ? (
          <div className="space-y-4">
            {pipelineSummary ? (
              <ProcessSummaryBanner
                summary={pipelineSummary}
                executionDurationMs={workflowDetail?.summary.executionDurationMs}
              />
            ) : null}
            <WorkflowStageView
              workflowId={workflowId}
              workflowDetail={workflowDetail}
              isLoadingWorkflow={isLoadingWorkflow}
              batches={batches}
              traces={traces}
              showOpenBatchButton={showOpenBatchButton}
              onNavigate={onNavigate}
            />
          </div>
        ) : null}

        {effectiveActiveStep === PipelineStageId.OUTBOUND ? (
          <OutboundStageView
            deliveries={deliveries}
            stageSummary={outboundStageSummary}
            recordFocusId={recordFocusId}
            recordFocusExternalId={recordFocusExternalId}
            canReplay={canReplay}
            onReplayDelivery={onReplayDelivery}
          />
        ) : null}
      </div>
    </div>
  );
}

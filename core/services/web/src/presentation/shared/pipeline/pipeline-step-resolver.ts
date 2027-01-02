import {
  type DataRecordRawEventLineage,
  DeliveryStatus,
  type LineageDeliverySummary,
  PipelineStageId,
  type PipelineStageIdValue,
  PipelineStageOutcomeKind,
  type PipelineStageOutcomeKindValue,
  type WorkflowExecutionDetail,
  WorkflowExecutionStatus,
  WorkflowPipelineStages,
  type WorkflowPipelineStagesValue,
  type WorkflowStageSummary,
} from '../../../domain';
import { formatInteger } from '../status-mapping';
import {
  formatDurationCompact,
  type PipelineStepperStep,
  type PipelineStepState,
} from './PipelineSharedBlocks';

export type PipelineStepId = PipelineStageIdValue;

export function mapOutcomeToStepState(outcome: PipelineStageOutcomeKindValue): PipelineStepState {
  switch (outcome) {
    case PipelineStageOutcomeKind.DATA_PROCESSED:
    case PipelineStageOutcomeKind.DELIVERED:
    case PipelineStageOutcomeKind.NO_NEW_DATA:
    case PipelineStageOutcomeKind.UNCHANGED_SKIPPED:
      return 'completed';
    case PipelineStageOutcomeKind.PARTIAL:
      return 'warning';
    case PipelineStageOutcomeKind.FAILED:
      return 'failed';
    case PipelineStageOutcomeKind.RUNNING:
      return 'pending';
    case PipelineStageOutcomeKind.NOT_APPLICABLE:
      return 'skipped';
  }
}

export function visibleStepIdsForShape(
  shape: WorkflowPipelineStagesValue | undefined,
): readonly PipelineStepId[] {
  if (shape === WorkflowPipelineStages.INBOUND_PROCESS) {
    return [PipelineStageId.INBOUND, PipelineStageId.WORKFLOW];
  }
  if (shape === WorkflowPipelineStages.PROCESS_OUTBOUND) {
    return [PipelineStageId.WORKFLOW, PipelineStageId.OUTBOUND];
  }
  return [PipelineStageId.INBOUND, PipelineStageId.WORKFLOW, PipelineStageId.OUTBOUND];
}

export function resolveInboundState(
  rawEvent: DataRecordRawEventLineage | null | undefined,
  fallbackSourceSystem: string | null | undefined,
): PipelineStepState {
  if (rawEvent) {
    const upper = rawEvent.status.toUpperCase();
    if (
      upper === 'FAILED' ||
      upper === 'QUARANTINED' ||
      upper === 'REJECTED_UNMAPPED_ROUTE' ||
      upper === 'REJECTED'
    ) {
      return 'failed';
    }
    return 'completed';
  }
  return fallbackSourceSystem ? 'completed' : 'skipped';
}

export function resolveWorkflowState(
  workflowDetail: WorkflowExecutionDetail | null | undefined,
  workflowId: string | null | undefined,
  isLoadingWorkflow: boolean,
): PipelineStepState {
  if (isLoadingWorkflow) return 'pending';
  if (workflowDetail) {
    const st = workflowDetail.summary.status;
    if (st === WorkflowExecutionStatus.COMPLETED) return 'completed';
    if (st === WorkflowExecutionStatus.PARTIAL) return 'warning';
    if (
      st === WorkflowExecutionStatus.FAILED ||
      st === WorkflowExecutionStatus.TERMINATED ||
      st === WorkflowExecutionStatus.TIMED_OUT ||
      st === WorkflowExecutionStatus.CANCELED
    ) {
      return 'failed';
    }
    return 'pending';
  }
  return workflowId ? 'completed' : 'skipped';
}

export function resolveOutboundState(
  deliveries: readonly LineageDeliverySummary[],
): PipelineStepState {
  if (deliveries.length === 0) return 'skipped';
  if (deliveries.some((d) => d.status === DeliveryStatus.FAILED)) return 'failed';
  if (
    deliveries.some(
      (d) => d.status === DeliveryStatus.RETRYING || d.status === DeliveryStatus.IN_FLIGHT,
    )
  ) {
    return 'pending';
  }
  return 'completed';
}

export function pickInitialStep(
  rawEvent: DataRecordRawEventLineage | null | undefined,
  inboundState: PipelineStepState,
  workflowState: PipelineStepState,
  outboundState: PipelineStepState,
  deliveries: readonly LineageDeliverySummary[],
  explicit?: PipelineStepId,
): PipelineStepId {
  if (explicit) return explicit;
  if (outboundState === 'failed') return PipelineStageId.OUTBOUND;
  if (inboundState === 'failed') return PipelineStageId.INBOUND;
  if (workflowState === 'failed') return PipelineStageId.WORKFLOW;
  if (rawEvent) return PipelineStageId.INBOUND;
  if (deliveries.length > 0) return PipelineStageId.OUTBOUND;
  return PipelineStageId.WORKFLOW;
}

export interface BuildPipelineStepsInput {
  readonly visibleStepIds: readonly PipelineStepId[];
  readonly rawEvent?: DataRecordRawEventLineage | null;
  readonly workflowId?: string | null;
  readonly workflowDetail?: WorkflowExecutionDetail | null;
  readonly deliveries: readonly LineageDeliverySummary[];
  readonly fallbackSourceSystem?: string | null;
  readonly inboundStageSummary: WorkflowStageSummary | null;
  readonly processStageSummary: WorkflowStageSummary | null;
  readonly outboundStageSummary: WorkflowStageSummary | null;
  readonly inboundState: PipelineStepState;
  readonly workflowState: PipelineStepState;
  readonly outboundState: PipelineStepState;
}

export function buildPipelineSteps(
  input: BuildPipelineStepsInput,
): readonly PipelineStepperStep<PipelineStepId>[] {
  const firstDlv = input.deliveries[0] ?? null;
  const inboundSubtitle =
    input.inboundStageSummary?.headline ??
    (input.rawEvent
      ? `${input.rawEvent.sourceSystem} · ${input.rawEvent.status}`
      : input.fallbackSourceSystem
        ? `${input.fallbackSourceSystem} · stream`
        : 'Not recorded');

  const workflowSubtitle =
    input.processStageSummary?.headline ??
    (input.workflowDetail
      ? `${input.workflowDetail.summary.status} · ${formatDurationCompact(input.workflowDetail.summary.executionDurationMs)}`
      : input.workflowId
        ? 'Linked workflow run'
        : 'No workflow linked');

  const outboundSubtitle =
    input.outboundStageSummary?.headline ??
    (firstDlv
      ? [
          firstDlv.targetSystem,
          firstDlv.httpStatusCode !== null ? `HTTP ${firstDlv.httpStatusCode}` : firstDlv.status,
          firstDlv.attemptCount && firstDlv.attemptCount > 1
            ? `${formatInteger(firstDlv.attemptCount)}x`
            : null,
          input.deliveries.length > 1 ? `+${input.deliveries.length - 1}` : null,
        ]
          .filter(Boolean)
          .join(' · ')
      : 'No outbound delivery');

  const allSteps: Record<PipelineStepId, PipelineStepperStep<PipelineStepId>> = {
    [PipelineStageId.INBOUND]: {
      id: PipelineStageId.INBOUND,
      label: input.inboundStageSummary?.label ?? 'Inbound',
      subtitle: inboundSubtitle,
      state: input.inboundState,
    },
    [PipelineStageId.WORKFLOW]: {
      id: PipelineStageId.WORKFLOW,
      label: input.processStageSummary?.label ?? 'Process',
      subtitle: workflowSubtitle,
      state: input.workflowState,
    },
    [PipelineStageId.OUTBOUND]: {
      id: PipelineStageId.OUTBOUND,
      label: input.outboundStageSummary?.label ?? 'Outbound',
      subtitle: outboundSubtitle,
      state: input.outboundState,
    },
  };
  return input.visibleStepIds.map((id) => allSteps[id]);
}

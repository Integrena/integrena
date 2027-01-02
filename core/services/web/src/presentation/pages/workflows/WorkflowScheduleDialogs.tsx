import type { ApiProblem } from '@integrena/ui/network';
import React, { useState } from 'react';
import {
  usePauseSchedule,
  useTriggerSchedule,
  useUnpauseSchedule,
} from '../../../application';
import type { WorkflowScheduleSummary } from '../../../domain';
import { AuditedActionDialog } from '../../shared';
import { TriggerScheduleDialog } from './TriggerScheduleDialog';

export interface WorkflowScheduleDialogsProps {
  readonly triggerSchedule: WorkflowScheduleSummary | null;
  readonly triggerError: ApiProblem | null;
  readonly isTriggerPending: boolean;
  readonly onCloseTrigger: () => void;
  readonly onConfirmTrigger: () => Promise<void>;
  readonly pauseResumeTarget: WorkflowScheduleSummary | null;
  readonly isPauseResumePending: boolean;
  readonly pauseResumeProblem: ApiProblem | null;
  readonly onClosePauseResume: () => void;
  readonly onConfirmPauseResume: (args: { readonly reason: string }) => Promise<boolean>;
}

export function useWorkflowScheduleControls(): {
  readonly isTriggerPending: boolean;
  readonly isPauseResumePending: boolean;
  readonly openTrigger: (schedule: WorkflowScheduleSummary) => void;
  readonly openPauseResume: (schedule: WorkflowScheduleSummary) => void;
  readonly dialogProps: WorkflowScheduleDialogsProps;
} {
  const [triggerSchedule, setTriggerSchedule] = useState<WorkflowScheduleSummary | null>(null);
  const [triggerError, setTriggerError] = useState<ApiProblem | null>(null);
  const [pauseResumeTarget, setPauseResumeTarget] = useState<WorkflowScheduleSummary | null>(null);

  const triggerMutation = useTriggerSchedule();
  const pauseMutation = usePauseSchedule();
  const unpauseMutation = useUnpauseSchedule();

  const activePauseResumeMutation = pauseResumeTarget?.paused ? unpauseMutation : pauseMutation;
  const pauseResumeProblem =
    activePauseResumeMutation.data && !activePauseResumeMutation.data.ok
      ? activePauseResumeMutation.data.error
      : null;

  const isTriggerPending = triggerMutation.isPending;
  const isPauseResumePending = pauseMutation.isPending || unpauseMutation.isPending;

  return {
    isTriggerPending,
    isPauseResumePending,
    openTrigger: (schedule) => {
      setTriggerError(null);
      setTriggerSchedule(schedule);
    },
    openPauseResume: (schedule) => {
      pauseMutation.reset();
      unpauseMutation.reset();
      setPauseResumeTarget(schedule);
    },
    dialogProps: {
      triggerSchedule,
      triggerError,
      isTriggerPending,
      onCloseTrigger: () => {
        setTriggerSchedule(null);
        setTriggerError(null);
      },
      onConfirmTrigger: async () => {
        if (!triggerSchedule) return;
        const res = await triggerMutation.mutateAsync(triggerSchedule.scheduleId);
        if (!res.ok) {
          setTriggerError(res.error);
          return;
        }
        setTriggerSchedule(null);
        setTriggerError(null);
      },
      pauseResumeTarget,
      isPauseResumePending,
      pauseResumeProblem,
      onClosePauseResume: () => {
        pauseMutation.reset();
        unpauseMutation.reset();
        setPauseResumeTarget(null);
      },
      onConfirmPauseResume: async ({ reason }) => {
        if (!pauseResumeTarget) return false;
        const res = pauseResumeTarget.paused
          ? await unpauseMutation.mutateAsync({
              scheduleId: pauseResumeTarget.scheduleId,
              reason,
            })
          : await pauseMutation.mutateAsync({
              scheduleId: pauseResumeTarget.scheduleId,
              reason,
            });
        return res.ok;
      },
    },
  };
}

export function WorkflowScheduleDialogs({
  triggerSchedule,
  triggerError,
  isTriggerPending,
  onCloseTrigger,
  onConfirmTrigger,
  pauseResumeTarget,
  isPauseResumePending,
  pauseResumeProblem,
  onClosePauseResume,
  onConfirmPauseResume,
}: WorkflowScheduleDialogsProps): React.JSX.Element {
  return (
    <>
      <TriggerScheduleDialog
        schedule={triggerSchedule}
        isPending={isTriggerPending}
        problem={triggerError}
        onClose={onCloseTrigger}
        onConfirm={onConfirmTrigger}
      />

      <AuditedActionDialog
        open={pauseResumeTarget !== null}
        onOpenChange={(open) => {
          if (!open) onClosePauseResume();
        }}
        title={pauseResumeTarget?.paused ? 'Resume Schedule' : 'Pause Schedule'}
        description={
          pauseResumeTarget?.paused
            ? 'Resuming restores automatic cadence execution.'
            : 'Pausing halts future automated runs until resumed.'
        }
        targetLabel="Schedule"
        targetId={pauseResumeTarget?.displayName ?? pauseResumeTarget?.scheduleId ?? ''}
        confirmLabel={pauseResumeTarget?.paused ? 'Confirm Resume' : 'Confirm Pause'}
        isPending={isPauseResumePending}
        problem={pauseResumeProblem}
        onConfirm={onConfirmPauseResume}
      />
    </>
  );
}

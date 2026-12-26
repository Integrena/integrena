import React from 'react';
import { useCancelWorkflow, useTerminateWorkflow } from '../../../application';
import { AuditedActionDialog } from '../../shared';

export interface WorkflowRunControlDialogProps {
  readonly actionMode: 'cancel' | 'terminate' | null;
  readonly workflowId: string;
  readonly runId: string | null;
  readonly onClose: () => void;
}

export function WorkflowRunControlDialog({
  actionMode,
  workflowId,
  runId,
  onClose,
}: WorkflowRunControlDialogProps): React.JSX.Element {
  const cancelWorkflow = useCancelWorkflow();
  const terminateWorkflow = useTerminateWorkflow();

  const activeMutation = actionMode === 'cancel' ? cancelWorkflow : terminateWorkflow;
  const activeProblem =
    activeMutation.data && !activeMutation.data.ok ? activeMutation.data.error : null;

  const handleConfirm = async ({ reason }: { readonly reason: string }): Promise<boolean> => {
    if (!actionMode || !runId) return false;
    const res =
      actionMode === 'cancel'
        ? await cancelWorkflow.mutateAsync({ workflowId, runId, reason })
        : await terminateWorkflow.mutateAsync({ workflowId, runId, reason });
    return res.ok;
  };

  return (
    <AuditedActionDialog
      open={actionMode !== null}
      onOpenChange={(open) => {
        if (!open) {
          cancelWorkflow.reset();
          terminateWorkflow.reset();
          onClose();
        }
      }}
      title={actionMode === 'cancel' ? 'Cancel Workflow Execution' : 'Force Terminate Workflow'}
      description={
        actionMode === 'cancel'
          ? 'Requests graceful cancellation.'
          : 'Immediately terminates this workflow execution.'
      }
      targetLabel="Workflow ID"
      targetId={workflowId}
      confirmLabel={actionMode === 'cancel' ? 'Confirm Cancel' : 'Confirm Force Terminate'}
      confirmVariant={actionMode === 'terminate' ? 'destructive' : 'default'}
      isPending={activeMutation.isPending}
      problem={activeProblem}
      onConfirm={handleConfirm}
    />
  );
}

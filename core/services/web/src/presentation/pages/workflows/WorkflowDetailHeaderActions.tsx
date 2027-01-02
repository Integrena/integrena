import { Button } from '@integrena/ui';
import { OctagonX, RefreshCw, RotateCcw, StopCircle } from 'lucide-react';
import React from 'react';

export interface WorkflowDetailHeaderActionsProps {
  readonly isFetching: boolean;
  readonly hasWorkflowId: boolean;
  readonly isRunning: boolean;
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
  readonly hasReplayTarget: boolean;
  readonly replayDisabledReason?: string;
  readonly onRefresh: () => void;
  readonly onRequestReplay: () => void;
  readonly onRequestCancel: () => void;
  readonly onRequestTerminate: () => void;
}

export function WorkflowDetailHeaderActions({
  isFetching,
  hasWorkflowId,
  isRunning,
  canOperate,
  canAdmin,
  hasReplayTarget,
  replayDisabledReason,
  onRefresh,
  onRequestReplay,
  onRequestCancel,
  onRequestTerminate,
}: WorkflowDetailHeaderActionsProps): React.JSX.Element {
  return (
    <>
      {canOperate && hasWorkflowId ? (
        <Button
          type="button"
          variant="outline"
          size="sm"
          disabled={!hasReplayTarget}
          title={!hasReplayTarget ? replayDisabledReason : 'Open 4-Stage Surgical Replay'}
          onClick={onRequestReplay}
          className="gap-1.5"
        >
          <RotateCcw aria-hidden="true" className="h-3.5 w-3.5" />
          <span>Replay from Stage...</span>
        </Button>
      ) : null}
      <Button
        type="button"
        variant="outline"
        size="sm"
        disabled={isFetching || !hasWorkflowId}
        onClick={onRefresh}
        className="gap-1.5"
      >
        <RefreshCw aria-hidden="true" className={`h-3.5 w-3.5 ${isFetching ? 'animate-spin' : ''}`} />
        <span>Refresh</span>
      </Button>
      {isRunning ? (
        <>
          <Button
            type="button"
            variant="outline"
            size="sm"
            className="gap-1.5"
            disabled={!canOperate}
            onClick={onRequestCancel}
          >
            <StopCircle aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Cancel Run</span>
          </Button>
          {canAdmin ? (
            <Button
              type="button"
              variant="destructiveGhost"
              size="sm"
              className="gap-1.5"
              onClick={onRequestTerminate}
            >
              <OctagonX aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Force Terminate</span>
            </Button>
          ) : null}
        </>
      ) : null}
    </>
  );
}

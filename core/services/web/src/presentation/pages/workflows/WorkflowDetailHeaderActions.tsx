import { Button } from '@integrena/ui';
import { OctagonX, RefreshCw, StopCircle } from 'lucide-react';
import React from 'react';

export interface WorkflowDetailHeaderActionsProps {
  readonly isFetching: boolean;
  readonly hasWorkflowId: boolean;
  readonly isRunning: boolean;
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
  readonly onRefresh: () => void;
  readonly onRequestCancel: () => void;
  readonly onRequestTerminate: () => void;
}

export function WorkflowDetailHeaderActions({
  isFetching,
  hasWorkflowId,
  isRunning,
  canOperate,
  canAdmin,
  onRefresh,
  onRequestCancel,
  onRequestTerminate,
}: WorkflowDetailHeaderActionsProps): React.JSX.Element {
  return (
    <>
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

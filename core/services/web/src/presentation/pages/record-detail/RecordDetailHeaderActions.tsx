import { Button } from '@integrena/ui';
import { ArrowUpRight, RefreshCw } from 'lucide-react';
import React from 'react';
import { buildWorkflowDefinitionTarget, type CockpitNavigateFn } from '../../shared';
import type { RecordDetailConnectionScope } from './record-detail-navigation';

export interface RecordDetailHeaderActionsProps {
  readonly workflowType: string | null;
  readonly linkedWorkflowId: string;
  readonly connectionScope?: RecordDetailConnectionScope;
  readonly isFetching: boolean;
  readonly onRefresh: () => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function RecordDetailHeaderActions({
  workflowType,
  linkedWorkflowId,
  connectionScope,
  isFetching,
  onRefresh,
  onNavigate,
}: RecordDetailHeaderActionsProps): React.JSX.Element {
  return (
    <>
      {workflowType && !connectionScope ? (
        <Button
          type="button"
          variant="outline"
          size="sm"
          className="gap-1.5"
          onClick={() => onNavigate(buildWorkflowDefinitionTarget(workflowType, linkedWorkflowId))}
        >
          <span>Open Workflow</span>
          <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
        </Button>
      ) : null}
      {linkedWorkflowId ? (
        <Button
          type="button"
          variant="outline"
          size="sm"
          className="gap-1.5"
          onClick={() => {
            if (connectionScope) {
              onNavigate({
                to: '/connections/$connectionId/entities/$entityId/runs/$workflowId',
                connectionId: connectionScope.connectionId,
                entityId: connectionScope.entityId,
                workflowId: linkedWorkflowId,
              });
              return;
            }
            onNavigate({
              to: '/workflows/$workflowId',
              workflowId: linkedWorkflowId,
            });
          }}
        >
          <span>Open Run</span>
          <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
        </Button>
      ) : null}
      <Button
        type="button"
        variant="outline"
        size="sm"
        disabled={isFetching}
        onClick={onRefresh}
        className="gap-1.5"
      >
        <RefreshCw aria-hidden="true" className={`h-3.5 w-3.5 ${isFetching ? 'animate-spin' : ''}`} />
        <span>Refresh</span>
      </Button>
    </>
  );
}

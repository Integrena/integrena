import { Button } from '@integrena/ui';
import { ArrowUpRight, Pause, Play, RefreshCw, Zap } from 'lucide-react';
import React from 'react';
import type { WorkflowCatalogItem, WorkflowScheduleSummary } from '../../../domain';
import type { CockpitNavigateFn } from '../../shared';

export interface WorkflowDefinitionHeaderActionsProps {
  readonly workflow: WorkflowCatalogItem | null;
  readonly singleSchedule: WorkflowScheduleSummary | null;
  readonly canOperate: boolean;
  readonly isTriggerPending: boolean;
  readonly isPauseResumePending: boolean;
  readonly isFetching: boolean;
  readonly onTriggerNow: (schedule: WorkflowScheduleSummary) => void;
  readonly onPauseResume: (schedule: WorkflowScheduleSummary) => void;
  readonly onRefresh: () => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowDefinitionHeaderActions({
  workflow,
  singleSchedule,
  canOperate,
  isTriggerPending,
  isPauseResumePending,
  isFetching,
  onTriggerNow,
  onPauseResume,
  onRefresh,
  onNavigate,
}: WorkflowDefinitionHeaderActionsProps): React.JSX.Element {
  return (
    <>
      {singleSchedule && !singleSchedule.paused && canOperate ? (
        <Button
          type="button"
          size="sm"
          className="gap-1.5"
          disabled={isTriggerPending}
          onClick={() => onTriggerNow(singleSchedule)}
        >
          <Zap aria-hidden="true" className="h-3.5 w-3.5" />
          <span>Trigger Now</span>
        </Button>
      ) : null}
      {singleSchedule && canOperate ? (
        <Button
          type="button"
          variant="outline"
          size="sm"
          className="gap-1.5"
          disabled={isPauseResumePending}
          onClick={() => onPauseResume(singleSchedule)}
        >
          {singleSchedule.paused ? (
            <Play aria-hidden="true" className="h-3.5 w-3.5" />
          ) : (
            <Pause aria-hidden="true" className="h-3.5 w-3.5" />
          )}
          <span>{singleSchedule.paused ? 'Resume' : 'Pause'}</span>
        </Button>
      ) : null}
      {workflow?.connectionId && workflow.connectionEntityId ? (
        <Button
          type="button"
          variant="outline"
          size="sm"
          className="gap-1.5"
          onClick={() =>
            onNavigate({
              to: '/connections/$connectionId/entities/$entityId',
              connectionId: workflow.connectionId!,
              entityId: workflow.connectionEntityId!,
            })
          }
        >
          <span>Open Connection</span>
          <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
        </Button>
      ) : null}
      <Button type="button" variant="outline" size="sm" className="gap-1.5" onClick={onRefresh}>
        <RefreshCw aria-hidden="true" className={`h-3.5 w-3.5 ${isFetching ? 'animate-spin' : ''}`} />
        <span>Refresh</span>
      </Button>
    </>
  );
}

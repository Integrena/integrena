import {
  Alert,
  AlertDescription,
  AlertTitle,
  formatLocalTimestamp,
  formatRelativeTime,
  PageHeader,
  Skeleton,
  StatusBadge,
} from '@integrena/ui';
import { AlertTriangle } from 'lucide-react';
import React, { useMemo } from 'react';
import { useOperatorSession, useWorkflowCatalog, useWorkflowSchedules } from '../../application';
import { canOperateCockpit } from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  getCategoryBadgeClass,
  mapOpsStatusTone,
} from '../shared';
import { formatTriggerKindLabel } from './workflows/workflow-helpers';
import { WorkflowDefinitionHeaderActions } from './workflows/WorkflowDefinitionHeaderActions';
import { WorkflowRunsTab } from './workflows/WorkflowRunsTab';
import {
  useWorkflowScheduleControls,
  WorkflowScheduleDialogs,
} from './workflows/WorkflowScheduleDialogs';

export interface WorkflowDefinitionPageProps {
  readonly workflowType: string;
  readonly connectionId?: string;
  readonly entityId?: string;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowDefinitionPage({
  workflowType,
  connectionId,
  entityId,
  onNavigate,
}: WorkflowDefinitionPageProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const trimmedType = workflowType.trim();
  const trimmedConnId = connectionId?.trim() || null;
  const trimmedEntityId = entityId?.trim() || null;

  const scheduleControls = useWorkflowScheduleControls();

  const catalogQuery = useWorkflowCatalog();
  const catalogItems = catalogQuery.data ?? [];
  const workflow = useMemo(
    () =>
      catalogItems.find((item) => {
        if (item.workflowType !== trimmedType) return false;
        if (trimmedConnId && trimmedEntityId) {
          return item.connectionId === trimmedConnId && item.connectionEntityId === trimmedEntityId;
        }
        return item.connectionEntityId === null;
      }) ?? null,
    [catalogItems, trimmedType, trimmedConnId, trimmedEntityId],
  );

  const schedulesQuery = useWorkflowSchedules(
    { workflowType: trimmedType, scheduleId: workflow?.scheduleId ?? undefined, pageSize: 25 },
    { enabled: Boolean(workflow) },
  );
  const schedules = schedulesQuery.data?.items ?? [];
  const singleSchedule = schedules.length === 1 ? (schedules[0] ?? null) : null;

  const subtitle = useMemo(() => {
    if (!workflow) return undefined;
    const triggerSummary = workflow.triggerKinds.map(formatTriggerKindLabel).join(' · ');
    const parts = [triggerSummary];
    if (singleSchedule?.paused) {
      parts.push('Schedule paused');
    } else if (singleSchedule?.cadenceLabel) {
      parts.push(singleSchedule.cadenceLabel);
    }
    if (workflow.nextScheduledRunUtc && !singleSchedule?.paused) {
      parts.push(
        `Next run ${formatRelativeTime(workflow.nextScheduledRunUtc)} (${formatLocalTimestamp(workflow.nextScheduledRunUtc)})`,
      );
    }
    return parts.join(' · ');
  }, [workflow, singleSchedule]);

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            <span>{workflow ? workflow.displayName : 'Workflow'}</span>
            {workflow?.latestRunStatus ? (
              <StatusBadge
                label={workflow.latestRunStatus}
                tone={mapOpsStatusTone(workflow.latestRunStatus)}
              />
            ) : null}
          </span>
        }
        description={
          workflow ? `${workflow.description}${subtitle ? ` (${subtitle})` : ''}` : undefined
        }
        backButton={{
          label: 'Back to Workflows',
          onClick: () => onNavigate({ to: '/workflows' }),
        }}
        actions={
          <WorkflowDefinitionHeaderActions
            workflow={workflow}
            singleSchedule={singleSchedule}
            canOperate={canOperate}
            isTriggerPending={scheduleControls.isTriggerPending}
            isPauseResumePending={scheduleControls.isPauseResumePending}
            isFetching={catalogQuery.isFetching}
            onTriggerNow={scheduleControls.openTrigger}
            onPauseResume={scheduleControls.openPauseResume}
            onRefresh={() => {
              void catalogQuery.refetch();
              void schedulesQuery.refetch();
            }}
            onNavigate={onNavigate}
          />
        }
      />

      {workflow && workflow.tags.length > 0 ? (
        <div className="flex flex-wrap items-center gap-1.5">
          {workflow.tags.map((tag) => (
            <span
              key={tag}
              className={`inline-flex items-center rounded border px-2 py-0.5 font-mono text-xs font-medium ${getCategoryBadgeClass(tag)}`}
            >
              {tag}
            </span>
          ))}
        </div>
      ) : null}

      <ApiProblemBanner
        problem={catalogQuery.problem}
        onRetry={() => void catalogQuery.refetch()}
      />

      {catalogQuery.isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-10 w-64 rounded-lg" />
          <Skeleton className="h-64 w-full rounded-lg" />
        </div>
      ) : catalogQuery.problem ? null : !workflow ? (
        <Alert variant="destructive">
          <AlertTriangle aria-hidden="true" className="h-4 w-4" />
          <AlertTitle>Workflow not found</AlertTitle>
          <AlertDescription>
            No registered workflow matches &ldquo;{trimmedType || 'unknown'}&rdquo;. Return to
            Workflows to browse active workflows.
          </AlertDescription>
        </Alert>
      ) : (
        <WorkflowRunsTab
          key={
            workflow.connectionEntityId
              ? `${workflow.workflowType}:${workflow.connectionEntityId}`
              : workflow.workflowType
          }
          catalogItems={catalogItems}
          autoRefresh={false}
          fixedWorkflowType={workflow.workflowType}
          fixedWorkflowIdPrefix={workflow.workflowIdPrefix ?? undefined}
          onNavigate={onNavigate}
        />
      )}

      <WorkflowScheduleDialogs {...scheduleControls.dialogProps} />
    </div>
  );
}

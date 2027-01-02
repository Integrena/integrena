import { Alert, AlertDescription, AlertTitle, PageHeader, Skeleton, StatusBadge } from '@integrena/ui';
import { AlertTriangle } from 'lucide-react';
import React, { useState } from 'react';
import {
  useLineageSearch,
  useOperatorSession,
  useWorkflowDetail,
  useWorkflowLinks,
} from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  WorkflowExecutionStatus,
  WorkflowRecordsTabMode,
  type WorkflowRecordsTabModeValue,
} from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  mapOpsStatusTone,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';
import { WorkflowDetailHeaderActions } from './workflows/WorkflowDetailHeaderActions';
import { type WorkflowDetailTab, WorkflowDetailTabs } from './workflows/WorkflowDetailTabs';
import { WorkflowRunControlDialog } from './workflows/WorkflowRunControlDialog';
import { WorkflowRunTraceBar } from './workflows/WorkflowRunTraceBar';
import {
  resolveDefaultWorkflowReplaySeed,
  resolveWorkflowDetailBackButton,
  type WorkflowDetailConnectionScope,
} from './workflows/workflow-helpers';

export interface WorkflowDetailPageProps {
  readonly workflowId: string;
  readonly connectionScope?: WorkflowDetailConnectionScope;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowDetailPage({
  workflowId,
  connectionScope,
  onNavigate,
}: WorkflowDetailPageProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const canAdmin = canExecuteReplay(capabilities);
  const trimmedWorkflowId = workflowId.trim();

  const [tabSelection, setTabSelection] = useState<{
    readonly workflowId: string;
    readonly tab: WorkflowDetailTab;
  }>({ workflowId: trimmedWorkflowId, tab: 'pipeline' });
  const [actionMode, setActionMode] = useState<'cancel' | 'terminate' | null>(null);
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  const detailQuery = useWorkflowDetail(trimmedWorkflowId);
  const detail = detailQuery.data;
  const linksQuery = useWorkflowLinks({
    workflowId: detail ? trimmedWorkflowId : '',
    limit: 20,
  });
  const linksTree = linksQuery.data;
  const hasConnectedRuns = Boolean(
    linksTree && (linksTree.parentLink !== null || linksTree.counts.total > 0),
  );
  const connectedCount = linksTree
    ? linksTree.counts.total + (linksTree.parentLink ? 1 : 0)
    : 0;

  const rawTab: WorkflowDetailTab =
    tabSelection.workflowId === trimmedWorkflowId ? tabSelection.tab : 'pipeline';
  const lineageQuery = useLineageSearch(detail?.traceId ?? detail?.correlationId ?? '');
  const linkedBatches = [] as const;
  const quarantinedEvents = detail?.quarantinedEvents ?? [];
  const totalQuarantined = quarantinedEvents.length;
  const isRunning = detail?.summary.status === WorkflowExecutionStatus.RUNNING;
  const batchRecords = detail?.batchRecords ?? [];
  const batchRecordsTotal = detail?.batchRecordsTotal ?? batchRecords.length;
  const isChildResponseRun = Boolean(linksTree?.parentLink !== null && linksTree !== undefined);
  const recordsTabMode: WorkflowRecordsTabModeValue = isChildResponseRun
    ? WorkflowRecordsTabMode.HIDDEN
    : (detail?.recordsTabMode ??
      (batchRecordsTotal > 0 ? WorkflowRecordsTabMode.SYNCED : WorkflowRecordsTabMode.HIDDEN));
  const activeTab: WorkflowDetailTab =
    (rawTab === 'connected' && !hasConnectedRuns) ||
    (rawTab === 'records' && recordsTabMode === WorkflowRecordsTabMode.HIDDEN) ||
    (rawTab === 'quarantine' && totalQuarantined === 0)
      ? 'pipeline'
      : rawTab;
  const workflowTraces =
    detail?.traces && detail.traces.length > 0 ? detail.traces : (lineageQuery.data?.traces ?? []);
  const deliveries = detail?.deliveries ?? [];
  const defaultReplaySeed = resolveDefaultWorkflowReplaySeed(detail, linkedBatches);

  return (
    <div className="space-y-6">
      <div className="space-y-2">
        <PageHeader
          title={
            <span className="flex flex-wrap items-center gap-2.5">
              <span>
                {detail
                  ? (detail.summary.displayName ?? detail.summary.workflowType)
                  : 'Workflow Execution'}
              </span>
              {detail ? (
                <StatusBadge
                  label={detail.summary.status}
                  tone={mapOpsStatusTone(detail.summary.status)}
                />
              ) : null}
            </span>
          }
          description={
            detail
              ? [detail.summary.triggerLabel, detail.summary.targetSummary]
                  .filter(Boolean)
                  .join(' · ') || undefined
              : undefined
          }
          backButton={resolveWorkflowDetailBackButton({
            detail,
            connectionScope,
            onNavigate,
          })}
          actions={
            <WorkflowDetailHeaderActions
              isFetching={detailQuery.isFetching}
              hasWorkflowId={Boolean(trimmedWorkflowId)}
              isRunning={isRunning}
              canOperate={canOperate}
              canAdmin={canAdmin}
              hasReplayTarget={defaultReplaySeed !== null}
              replayDisabledReason="No replayable batches, raw events, or deliveries recorded for this run"
              onRefresh={() => void detailQuery.refetch()}
              onRequestReplay={() => {
                if (defaultReplaySeed) setReplaySeed(defaultReplaySeed);
              }}
              onRequestCancel={() => setActionMode('cancel')}
              onRequestTerminate={() => setActionMode('terminate')}
            />
          }
        />

        {detail ? (
          <WorkflowRunTraceBar
            workflowType={detail.summary.workflowType}
            workflowId={detail.summary.workflowId}
            traceId={detail.traceId}
            correlationId={detail.correlationId}
            parentLink={linksTree?.parentLink ?? null}
            onNavigate={onNavigate}
          />
        ) : null}
      </div>

      <ApiProblemBanner problem={detailQuery.problem} onRetry={() => void detailQuery.refetch()} />
      {!detailQuery.problem && lineageQuery.problem ? (
        <ApiProblemBanner problem={lineageQuery.problem} onRetry={() => void lineageQuery.refetch()} />
      ) : null}

      {!trimmedWorkflowId ? (
        <Alert variant="destructive">
          <AlertTriangle aria-hidden="true" className="h-4 w-4" />
          <AlertTitle>Invalid Workflow Identifier</AlertTitle>
          <AlertDescription>Return to Workflows to select a valid execution.</AlertDescription>
        </Alert>
      ) : detailQuery.isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-10 w-64 rounded-lg" />
          <Skeleton className="h-64 w-full rounded-lg" />
        </div>
      ) : detail ? (
        <WorkflowDetailTabs
          workflowId={trimmedWorkflowId}
          activeTab={activeTab}
          onTabChange={(tab) => setTabSelection({ workflowId: trimmedWorkflowId, tab })}
          detail={detail}
          connectionScope={connectionScope}
          linkedBatches={linkedBatches}
          workflowTraces={workflowTraces}
          deliveries={deliveries}
          batchRecords={batchRecords}
          batchRecordsTotal={batchRecordsTotal}
          recordsTabMode={recordsTabMode}
          quarantinedEvents={quarantinedEvents}
          totalQuarantined={totalQuarantined}
          hasConnectedRuns={hasConnectedRuns}
          connectedCount={connectedCount}
          isLoadingBatches={lineageQuery.isLoading}
          canOperate={canOperate}
          onRequestReplay={setReplaySeed}
          onNavigate={onNavigate}
        />
      ) : null}

      <WorkflowRunControlDialog
        actionMode={actionMode}
        workflowId={detail?.summary.workflowId ?? workflowId}
        runId={detail?.summary.runId ?? null}
        onClose={() => setActionMode(null)}
      />

      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}

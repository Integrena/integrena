import {
  Alert,
  AlertDescription,
  AlertTitle,
  PageHeader,
  Skeleton,
  StatusBadge,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import { AlertTriangle } from 'lucide-react';
import React, { useState } from 'react';
import { useLineageSearch, useOperatorSession, useWorkflowDetail } from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  ReplayStage,
  ReplayTargetType,
  WorkflowExecutionStatus,
} from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatInteger,
  mapOpsStatusTone,
  RecordPipelinePanel,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';
import { WorkflowDetailHeaderActions } from './workflows/WorkflowDetailHeaderActions';
import { WorkflowLinksTreePanel } from './workflows/WorkflowLinksTreePanel';
import { WorkflowQuarantineTab } from './workflows/WorkflowQuarantineTab';
import { WorkflowRecordsTab } from './workflows/WorkflowRecordsTab';
import { WorkflowRunControlDialog } from './workflows/WorkflowRunControlDialog';
import { WorkflowRunTraceBar } from './workflows/WorkflowRunTraceBar';
import {
  buildWorkflowRunRecordTarget,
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
    readonly tab: 'pipeline' | 'records' | 'quarantine';
  }>({ workflowId: trimmedWorkflowId, tab: 'pipeline' });
  const activeTab = tabSelection.workflowId === trimmedWorkflowId ? tabSelection.tab : 'pipeline';
  const [actionMode, setActionMode] = useState<'cancel' | 'terminate' | null>(null);
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  const detailQuery = useWorkflowDetail(trimmedWorkflowId);
  const detail = detailQuery.data;
  const lineageQuery = useLineageSearch(detail?.traceId ?? detail?.correlationId ?? '');
  const linkedBatches = lineageQuery.data?.batches ?? [];
  const quarantinedEvents = detail?.quarantinedEvents ?? [];
  const totalQuarantined =
    linkedBatches.reduce((sum, b) => sum + b.quarantinedRowCount, 0) + quarantinedEvents.length;
  const isRunning = detail?.summary.status === WorkflowExecutionStatus.RUNNING;
  const batchRecords = detail?.batchRecords ?? [];
  const batchRecordsTotal = detail?.batchRecordsTotal ?? batchRecords.length;
  const workflowTraces =
    detail?.traces && detail.traces.length > 0 ? detail.traces : (lineageQuery.data?.traces ?? []);
  const deliveries = detail?.deliveries ?? [];
  const defaultReplaySeed = resolveDefaultWorkflowReplaySeed(detail, linkedBatches);

  return (
    <div className="space-y-6">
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

      <ApiProblemBanner problem={detailQuery.problem} onRetry={() => void detailQuery.refetch()} />
      {!detailQuery.problem && lineageQuery.problem ? (
        <ApiProblemBanner problem={lineageQuery.problem} onRetry={() => void lineageQuery.refetch()} />
      ) : null}

      {detail ? (
        <div className="space-y-4">
          <WorkflowRunTraceBar
            workflowType={detail.summary.workflowType}
            workflowId={detail.summary.workflowId}
            traceId={detail.traceId}
            correlationId={detail.correlationId}
            onNavigate={onNavigate}
          />
          <WorkflowLinksTreePanel
            key={detail.summary.workflowId}
            workflowId={detail.summary.workflowId}
            currentDisplayName={detail.summary.displayName ?? detail.summary.workflowType}
            currentStatus={detail.summary.status}
            onNavigate={onNavigate}
          />
        </div>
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
        <Tabs
          key={trimmedWorkflowId}
          value={activeTab}
          onValueChange={(val) =>
            setTabSelection({
              workflowId: trimmedWorkflowId,
              tab: val === 'records' ? 'records' : val === 'quarantine' ? 'quarantine' : 'pipeline',
            })
          }
          className="space-y-6"
        >
          <TabsList variant="underline">
            <TabsTrigger value="pipeline" variant="underline">Pipeline</TabsTrigger>
            <TabsTrigger value="records" variant="underline">{`Data (${formatInteger(batchRecordsTotal)})`}</TabsTrigger>
            <TabsTrigger value="quarantine" variant="underline">{`Quarantine (${formatInteger(totalQuarantined)})`}</TabsTrigger>
          </TabsList>

          <TabsContent value="pipeline" className="m-0 space-y-6 outline-none">
            <RecordPipelinePanel
              rawEvent={detail.rawEvent ?? null}
              workflowId={detail.summary.workflowId}
              workflowDetail={detail}
              batches={linkedBatches}
              traces={workflowTraces}
              deliveries={deliveries}
              showOpenBatchButton={false}
              canReplay={canOperate}
              onReplayDelivery={(dlv) =>
                setReplaySeed({
                  targetId: dlv.id,
                  targetType: ReplayTargetType.RECORD,
                  targetStage: ReplayStage.EGRESS,
                  correlationId: dlv.correlationId ?? detail.correlationId ?? null,
                  originalTraceId: dlv.traceId ?? detail.traceId ?? null,
                })
              }
              onNavigate={onNavigate}
            />
          </TabsContent>

          <TabsContent value="records" className="m-0 space-y-6 outline-none">
            <WorkflowRecordsTab
              records={batchRecords}
              totalCount={batchRecordsTotal}
              pipelineSummary={detail.pipelineSummary ?? null}
              onSelectRecord={(record) =>
                onNavigate(
                  buildWorkflowRunRecordTarget({
                    workflowId: detail.summary.workflowId,
                    entityKey: record.entityKey,
                    recordId: record.recordId,
                    connectionScope,
                  }),
                )
              }
            />
          </TabsContent>

          <TabsContent value="quarantine" className="m-0 space-y-6 outline-none">
            <WorkflowQuarantineTab
              batches={linkedBatches}
              quarantinedEvents={quarantinedEvents}
              isLoadingBatches={lineageQuery.isLoading}
              canOperate={canOperate}
            />
          </TabsContent>
        </Tabs>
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

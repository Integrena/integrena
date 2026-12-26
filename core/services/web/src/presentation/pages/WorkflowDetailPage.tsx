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
import {
  useCancelWorkflow,
  useLineageSearch,
  useOperatorSession,
  useTerminateWorkflow,
  useWorkflowDetail,
} from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  ReplayStage,
  ReplayTargetType,
  WorkflowExecutionStatus,
} from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
  mapOpsStatusTone,
  RecordPipelinePanel,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';
import { WorkflowDetailHeaderActions } from './workflows/WorkflowDetailHeaderActions';
import { WorkflowQuarantineTab } from './workflows/WorkflowQuarantineTab';
import { WorkflowRecordsTab } from './workflows/WorkflowRecordsTab';

export interface WorkflowDetailPageProps {
  readonly workflowId: string;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowDetailPage({
  workflowId,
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
  const activeTab =
    tabSelection.workflowId === trimmedWorkflowId ? tabSelection.tab : 'pipeline';
  const setActiveTab = (tab: 'pipeline' | 'records' | 'quarantine'): void => {
    setTabSelection({ workflowId: trimmedWorkflowId, tab });
  };
  const [actionMode, setActionMode] = useState<'cancel' | 'terminate' | null>(null);
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  const detailQuery = useWorkflowDetail(trimmedWorkflowId);
  const cancelWorkflow = useCancelWorkflow();
  const terminateWorkflow = useTerminateWorkflow();

  const detail = detailQuery.data;
  const lineageQuery = useLineageSearch(detail?.traceId ?? detail?.correlationId ?? '');
  const linkedBatches = lineageQuery.data?.batches ?? [];
  const totalQuarantined = linkedBatches.reduce((sum, b) => sum + b.quarantinedRowCount, 0);
  const isRunning = detail?.summary.status === WorkflowExecutionStatus.RUNNING;
  const batchRecords = detail?.batchRecords ?? [];
  const deliveries = detail?.deliveries ?? [];

  const activeMutation = actionMode === 'cancel' ? cancelWorkflow : terminateWorkflow;
  const activeProblem =
    activeMutation.data && !activeMutation.data.ok ? activeMutation.data.error : null;

  const handleConfirmAction = async ({
    reason,
  }: {
    readonly reason: string;
  }): Promise<boolean> => {
    if (!actionMode || !detail) return false;
    const res =
      actionMode === 'cancel'
        ? await cancelWorkflow.mutateAsync({
            workflowId: detail.summary.workflowId,
            runId: detail.summary.runId,
            reason,
          })
        : await terminateWorkflow.mutateAsync({
            workflowId: detail.summary.workflowId,
            runId: detail.summary.runId,
            reason,
          });
    return res.ok;
  };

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
        backButton={{
          label: 'Back to Workflows',
          onClick: () => onNavigate({ to: '/workflows' }),
        }}
        actions={
          <WorkflowDetailHeaderActions
            isFetching={detailQuery.isFetching}
            hasWorkflowId={Boolean(trimmedWorkflowId)}
            isRunning={isRunning}
            canOperate={canOperate}
            canAdmin={canAdmin}
            onRefresh={() => void detailQuery.refetch()}
            onRequestCancel={() => {
              cancelWorkflow.reset();
              setActionMode('cancel');
            }}
            onRequestTerminate={() => {
              terminateWorkflow.reset();
              setActionMode('terminate');
            }}
          />
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem}
        onRetry={() => void detailQuery.refetch()}
      />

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
            setActiveTab(
              val === 'records' ? 'records' : val === 'quarantine' ? 'quarantine' : 'pipeline',
            )
          }
          className="space-y-6"
        >
          <TabsList variant="underline">
            <TabsTrigger value="pipeline" variant="underline">
              Pipeline
            </TabsTrigger>
            <TabsTrigger value="records" variant="underline">
              {`Records (${batchRecords.length})`}
            </TabsTrigger>
            <TabsTrigger value="quarantine" variant="underline">
              {`Quarantine (${totalQuarantined})`}
            </TabsTrigger>
          </TabsList>

          <TabsContent value="pipeline" className="m-0 space-y-6 outline-none">
            <RecordPipelinePanel
              rawEvent={detail.rawEvent ?? null}
              workflowId={detail.summary.workflowId}
              workflowDetail={detail}
              batches={linkedBatches}
              deliveries={deliveries}
              showOpenBatchButton={false}
              canReplay={canOperate}
              initialStep="workflow"
              onReplayDelivery={(dlv) =>
                setReplaySeed({
                  targetId: dlv.id,
                  targetType: ReplayTargetType.RECORD,
                  targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
                  correlationId: dlv.correlationId ?? detail.correlationId ?? null,
                  originalTraceId: dlv.traceId ?? detail.traceId ?? null,
                })
              }
              onNavigate={onNavigate}
            />
          </TabsContent>

          <TabsContent value="records" className="m-0 space-y-6 outline-none">
            <WorkflowRecordsTab records={batchRecords} onNavigate={onNavigate} />
          </TabsContent>

          <TabsContent value="quarantine" className="m-0 space-y-6 outline-none">
            <WorkflowQuarantineTab
              batches={linkedBatches}
              isLoadingBatches={lineageQuery.isLoading}
              canOperate={canOperate}
            />
          </TabsContent>
        </Tabs>
      ) : null}

      <AuditedActionDialog
        open={actionMode !== null}
        onOpenChange={(open) => {
          if (!open) setActionMode(null);
        }}
        title={actionMode === 'cancel' ? 'Cancel Workflow Execution' : 'Force Terminate Workflow'}
        description={
          actionMode === 'cancel'
            ? 'Requests graceful cancellation.'
            : 'Immediately terminates this workflow execution.'
        }
        targetLabel="Workflow ID"
        targetId={detail?.summary.workflowId ?? workflowId}
        confirmLabel={actionMode === 'cancel' ? 'Confirm Cancel' : 'Confirm Force Terminate'}
        confirmVariant={actionMode === 'terminate' ? 'destructive' : 'default'}
        isPending={activeMutation.isPending}
        problem={activeProblem}
        onConfirm={handleConfirmAction}
      />

      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}

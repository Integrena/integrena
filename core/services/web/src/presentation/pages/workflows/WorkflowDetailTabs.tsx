import { Tabs, TabsContent, TabsList, TabsTrigger } from '@integrena/ui';
import React from 'react';
import {
  type DataRecordRawEventLineage,
  type LineageBatchSummary,
  type LineageDeliverySummary,
  type LineageTraceItem,
  ReplayStage,
  ReplayTargetType,
  type WorkflowBatchRecord,
  type WorkflowExecutionDetail,
  WorkflowRecordsTabMode,
  type WorkflowRecordsTabModeValue,
} from '../../../domain';
import {
  type CockpitNavigateFn,
  formatInteger,
  RecordPipelinePanel,
  type ReplaySeed,
} from '../../shared';
import { WorkflowLinksTreePanel } from './WorkflowLinksTreePanel';
import { WorkflowQuarantineTab } from './WorkflowQuarantineTab';
import { WorkflowRecordsTab } from './WorkflowRecordsTab';
import {
  buildWorkflowRunRecordTarget,
  type WorkflowDetailConnectionScope,
} from './workflow-helpers';

export type WorkflowDetailTab = 'pipeline' | 'connected' | 'records' | 'quarantine';

export interface WorkflowDetailTabsProps {
  readonly workflowId: string;
  readonly activeTab: WorkflowDetailTab;
  readonly onTabChange: (tab: WorkflowDetailTab) => void;
  readonly detail: WorkflowExecutionDetail;
  readonly connectionScope?: WorkflowDetailConnectionScope;
  readonly linkedBatches: readonly LineageBatchSummary[];
  readonly workflowTraces: readonly LineageTraceItem[];
  readonly deliveries: readonly LineageDeliverySummary[];
  readonly batchRecords: readonly WorkflowBatchRecord[];
  readonly batchRecordsTotal: number;
  readonly recordsTabMode?: WorkflowRecordsTabModeValue;
  readonly quarantinedEvents: readonly DataRecordRawEventLineage[];
  readonly totalQuarantined: number;
  readonly hasConnectedRuns: boolean;
  readonly connectedCount: number;
  readonly isLoadingBatches: boolean;
  readonly canOperate: boolean;
  readonly onRequestReplay: (seed: ReplaySeed) => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowDetailTabs({
  workflowId,
  activeTab,
  onTabChange,
  detail,
  connectionScope,
  linkedBatches,
  workflowTraces,
  deliveries,
  batchRecords,
  batchRecordsTotal,
  recordsTabMode,
  quarantinedEvents,
  totalQuarantined,
  hasConnectedRuns,
  connectedCount,
  isLoadingBatches,
  canOperate,
  onRequestReplay,
  onNavigate,
}: WorkflowDetailTabsProps): React.JSX.Element {
  const effectiveRecordsMode: WorkflowRecordsTabModeValue =
    recordsTabMode ??
    (batchRecordsTotal > 0 ? WorkflowRecordsTabMode.SYNCED : WorkflowRecordsTabMode.HIDDEN);
  const hasItems = effectiveRecordsMode !== WorkflowRecordsTabMode.HIDDEN && batchRecordsTotal > 0;
  const recordsTabLabel =
    effectiveRecordsMode === WorkflowRecordsTabMode.ITEMS ? 'Items' : 'Synced Records';
  const hasQuarantine = totalQuarantined > 0;

  return (
    <Tabs
      key={workflowId}
      value={activeTab}
      onValueChange={(val) =>
        onTabChange(
          val === 'connected' || val === 'records' || val === 'quarantine' ? val : 'pipeline',
        )
      }
      className="space-y-6"
    >
      <TabsList variant="underline">
        <TabsTrigger value="pipeline" variant="underline">
          Pipeline
        </TabsTrigger>
        {hasConnectedRuns ? (
          <TabsTrigger value="connected" variant="underline">
            {`Linked Runs (${formatInteger(connectedCount)})`}
          </TabsTrigger>
        ) : null}
        {hasItems ? (
          <TabsTrigger value="records" variant="underline">
            {`${recordsTabLabel} (${formatInteger(batchRecordsTotal)})`}
          </TabsTrigger>
        ) : null}
        {hasQuarantine ? (
          <TabsTrigger
            value="quarantine"
            variant="underline"
            className="text-destructive data-[state=active]:text-destructive"
          >
            {`Quarantine (${formatInteger(totalQuarantined)})`}
          </TabsTrigger>
        ) : null}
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
            onRequestReplay({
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

      {hasConnectedRuns ? (
        <TabsContent value="connected" className="m-0 space-y-6 outline-none">
          <WorkflowLinksTreePanel
            key={detail.summary.workflowId}
            workflowId={detail.summary.workflowId}
            onNavigate={onNavigate}
          />
        </TabsContent>
      ) : null}

      {hasItems ? (
        <TabsContent value="records" className="m-0 space-y-6 outline-none">
          <WorkflowRecordsTab
            records={batchRecords}
            totalCount={batchRecordsTotal}
            mode={effectiveRecordsMode === WorkflowRecordsTabMode.ITEMS ? 'items' : 'synced'}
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
      ) : null}

      {hasQuarantine ? (
        <TabsContent value="quarantine" className="m-0 space-y-6 outline-none">
          <WorkflowQuarantineTab
            batches={linkedBatches}
            quarantinedEvents={quarantinedEvents}
            isLoadingBatches={isLoadingBatches}
            canOperate={canOperate}
          />
        </TabsContent>
      ) : null}
    </Tabs>
  );
}

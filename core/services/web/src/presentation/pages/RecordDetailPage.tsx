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
import { Lock } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useConnectionEntityRecordDetail,
  useDataEntityRecordDetail,
  useOperatorSession,
  useWorkflowDetail,
} from '../../application';
import { canOperateCockpit, PlatformCapability, ReplayStage, ReplayTargetType } from '../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  mapOpsStatusTone,
  RecordPipelinePanel,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';
import { RecordDataTab } from './record-detail/RecordDataTab';
import { RecordDetailHeaderActions } from './record-detail/RecordDetailHeaderActions';
import {
  resolveRecordDisplayTitle,
  resolveRecordFallbackMeta,
} from './record-detail/record-detail-helpers';
import {
  type RecordDetailConnectionScope,
  type RecordDetailWorkflowDefinitionScope,
  type RecordDetailWorkflowScope,
  resolveRecordDetailBackButton,
} from './record-detail/record-detail-navigation';

export type {
  RecordDetailConnectionScope,
  RecordDetailWorkflowDefinitionScope,
  RecordDetailWorkflowScope,
};

export type RecordDetailPageProps =
  | {
      readonly entityKey: string;
      readonly recordId: string;
      readonly connectionScope?: undefined;
      readonly workflowScope?: RecordDetailWorkflowScope;
      readonly workflowDefinitionScope?: RecordDetailWorkflowDefinitionScope;
      readonly onNavigate: CockpitNavigateFn;
    }
  | {
      readonly entityKey?: undefined;
      readonly recordId: string;
      readonly connectionScope: RecordDetailConnectionScope;
      readonly workflowScope?: undefined;
      readonly workflowDefinitionScope?: undefined;
      readonly onNavigate: CockpitNavigateFn;
    };

export function RecordDetailPage(props: RecordDetailPageProps): React.JSX.Element {
  const { recordId, connectionScope, workflowScope, workflowDefinitionScope, onNavigate } = props;
  const entityKey = props.connectionScope ? '' : props.entityKey;
  const { capabilities } = useOperatorSession();
  const canReplay = canOperateCockpit(capabilities);
  const connDetailQuery = useConnectionEntityRecordDetail(
    connectionScope?.connectionId ?? '',
    connectionScope?.entityId ?? '',
    connectionScope ? recordId : '',
  );
  const explorerDetailQuery = useDataEntityRecordDetail(
    connectionScope ? '' : entityKey,
    connectionScope ? '' : recordId,
  );
  const detailQuery = connectionScope ? connDetailQuery : explorerDetailQuery;
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  const detail = detailQuery.data;
  const linkedWorkflowId = detail?.lineage.workflowId ?? '';
  const workflowDetailQuery = useWorkflowDetail(linkedWorkflowId);

  const displayTitle = useMemo(
    () => resolveRecordDisplayTitle(detail, recordId),
    [detail, recordId],
  );
  const meta = useMemo(
    () => resolveRecordFallbackMeta(detail, displayTitle),
    [detail, displayTitle],
  );

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            <span>{displayTitle}</span>
            {meta.lifecycleBadgeValue ? (
              <StatusBadge
                label={meta.lifecycleBadgeValue}
                tone={mapOpsStatusTone(meta.lifecycleBadgeValue)}
              />
            ) : null}
          </span>
        }
        backButton={resolveRecordDetailBackButton({
          connectionScope,
          workflowScope,
          workflowDefinitionScope,
          resolvedEntityKey: detail?.entityKey ?? entityKey,
          onNavigate,
        })}
        actions={
          <RecordDetailHeaderActions
            workflowType={workflowDetailQuery.data?.summary.workflowType ?? null}
            linkedWorkflowId={linkedWorkflowId}
            connectionScope={connectionScope}
            isFetching={detailQuery.isFetching}
            onRefresh={() => void detailQuery.refetch()}
            onNavigate={onNavigate}
          />
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem}
        onRetry={() => void detailQuery.refetch()}
      />

      {detail?.piiMasked ? (
        <Alert className="border-status-warning-border bg-status-warning-bg">
          <Lock aria-hidden="true" className="h-4 w-4 text-status-warning-fg" />
          <AlertTitle className="text-sm font-medium text-foreground">
            Protected Personal Information Masked
          </AlertTitle>
          <AlertDescription className="text-xs text-muted-foreground">
            Grant the {PlatformCapability.PII_VIEWER} capability to inspect unmasked customer
            attributes (audited).
          </AlertDescription>
        </Alert>
      ) : null}

      {detailQuery.isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-10 w-64 rounded-lg" />
          <Skeleton className="h-56 w-full rounded-lg" />
        </div>
      ) : null}

      {detail ? (
        <Tabs
          key={`${
            connectionScope
              ? `${connectionScope.connectionId}:${connectionScope.entityId}`
              : (detail.entityKey ?? entityKey)
          }:${recordId}`}
          defaultValue="data"
          className="w-full space-y-6"
        >
          <TabsList variant="underline">
            <TabsTrigger value="data" variant="underline">
              Data
            </TabsTrigger>
            <TabsTrigger value="pipeline" variant="underline">
              Pipeline
            </TabsTrigger>
          </TabsList>

          <TabsContent value="data" className="m-0 space-y-6 outline-none">
            <RecordDataTab
              detail={detail}
              canReplay={canReplay}
              onReplayGemEntry={(entry) =>
                setReplaySeed({
                  targetId: entry.id,
                  targetType: ReplayTargetType.RECORD,
                  targetStage: ReplayStage.EGRESS,
                  correlationId: entry.groupId,
                  originalTraceId: entry.lastTraceId,
                })
              }
              onNavigate={onNavigate}
            />
          </TabsContent>

          <TabsContent value="pipeline" className="m-0 space-y-6 outline-none">
            <RecordPipelinePanel
              rawEvent={detail.lineage.rawEvent}
              workflowId={linkedWorkflowId || null}
              workflowDetail={workflowDetailQuery.data ?? null}
              isLoadingWorkflow={workflowDetailQuery.isLoading}
              batches={detail.lineage.batches}
              traces={detail.lineage.traces}
              deliveries={detail.lineage.deliveries}
              recordFocusId={detail.recordId}
              recordFocusExternalId={meta.externalRecordKey}
              fallbackSourceSystem={meta.fallbackSourceSystem}
              fallbackReceivedAtUtc={meta.fallbackReceivedAtUtc}
              showOpenBatchButton
              canReplay={canReplay}
              onReplayDelivery={(dlv) => {
                const primaryTrace = detail.lineage.traces[0];
                setReplaySeed({
                  targetId: dlv.id,
                  targetType: ReplayTargetType.RECORD,
                  targetStage: ReplayStage.EGRESS,
                  correlationId: dlv.correlationId ?? primaryTrace?.correlationId ?? null,
                  originalTraceId: primaryTrace?.traceId ?? null,
                });
              }}
              onNavigate={onNavigate}
            />
          </TabsContent>
        </Tabs>
      ) : null}

      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}

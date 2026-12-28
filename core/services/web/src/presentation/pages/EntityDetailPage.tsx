import { Button, Skeleton, Tabs, TabsContent } from '@integrena/ui';
import React, { useEffect, useMemo, useState } from 'react';
import {
  useConnectionDetail,
  useEntityInboundEvents,
  useEntityRuns,
  useOperatorSession,
} from '../../application';
import { canExecuteReplay, canOperateCockpit, SyncMode, SyncStrategy } from '../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, type EntityDetailTab } from '../shared';
import { parseEntitySchema } from './connections/entity/entity-helpers';
import { EntityDataTab } from './connections/entity/EntityDataTab';
import { EntityDetailHeader } from './connections/entity/EntityDetailHeader';
import { EntityDetailTabBar } from './connections/entity/EntityDetailTabBar';
import { EntityInboundEventsTab } from './connections/entity/EntityInboundEventsTab';
import { EntityQuarantineTab } from './connections/entity/EntityQuarantineTab';
import { EntityRunsTab } from './connections/entity/EntityRunsTab';
import { EntitySchemaTab } from './connections/entity/EntitySchemaTab';
import { EntitySettingsTab } from './connections/entity/EntitySettingsTab';
import { useEntityDetailActions } from './connections/entity/use-entity-detail-actions';

const VALID_ENTITY_TABS: ReadonlySet<string> = new Set([
  'data', 'runs', 'events', 'quarantine', 'schema', 'settings',
]);

export interface EntityDetailPageProps {
  readonly connectionId: string;
  readonly entityId: string;
  readonly initialTab?: EntityDetailTab;
  readonly onNavigate: CockpitNavigateFn;
}

export function EntityDetailPage({
  connectionId,
  entityId,
  initialTab,
  onNavigate,
}: EntityDetailPageProps): React.JSX.Element {
  const detailQuery = useConnectionDetail(connectionId);
  const conn = detailQuery.data?.connection;
  const entity = useMemo(
    () => detailQuery.data?.entities.find((item) => item.id === entityId) ?? null,
    [detailQuery.data?.entities, entityId],
  );
  const isWebhookStream = entity?.syncMode === SyncMode.WEBHOOK;
  const runsQuery = useEntityRuns(connectionId, entityId, {
    enabled: Boolean(entity) && !isWebhookStream,
    watchSchedule: Boolean(entity?.isEnabled && entity.syncMode === SyncMode.SCHEDULED),
  });
  const eventsSummaryQuery = useEntityInboundEvents(
    { connectionId, entityId, limit: 1, offset: 0 },
    { enabled: Boolean(entity) && isWebhookStream },
  );
  const session = useOperatorSession();
  const canOperate = canOperateCockpit(session.capabilities);
  const canAdmin = canExecuteReplay(session.capabilities);
  const runs = runsQuery.data ?? [];
  const inboundEventsTotal = eventsSummaryQuery.data?.totalCount ?? 0;
  const quarantinedEventsTotal = eventsSummaryQuery.data?.quarantinedCount ?? 0;

  const [activeTab, setActiveTab] = useState<EntityDetailTab>(initialTab ?? 'data');
  const [unfilteredRecordsTotal, setUnfilteredRecordsTotal] = useState<number | null>(null);
  useEffect(() => {
    setActiveTab(initialTab ?? 'data');
    setUnfilteredRecordsTotal(null);
  }, [connectionId, entityId, initialTab]);

  const parsedSchema = useMemo(
    () =>
      entity
        ? parseEntitySchema(entity.entitySchema)
        : { primaryKey: null, cursorField: null, fields: [] },
    [entity],
  );

  const actions = useEntityDetailActions({
    connectionId,
    entityId,
    entity,
    runs,
    detailRefetch: detailQuery.refetch,
    runsRefetch: runsQuery.refetch,
  });

  if (detailQuery.isLoading) {
    return (
      <div className="space-y-4">
        <Skeleton className="h-12 rounded-lg" />
        <Skeleton className="h-24 rounded-lg" />
        <Skeleton className="h-64 rounded-lg" />
      </div>
    );
  }

  const entityTotalCount = unfilteredRecordsTotal ?? entity?.totalRecordsSynced ?? 0;

  return (
    <div className="space-y-6">
      <EntityDetailHeader
        connectionId={connectionId}
        entityId={entityId}
        conn={conn}
        entity={entity}
        latestRun={actions.latestRun}
        entityTotalCount={entityTotalCount}
        quarantinedEventsCount={quarantinedEventsTotal}
        isFetching={detailQuery.isFetching || runsQuery.isFetching || eventsSummaryQuery.isFetching}
        canOperate={canOperate}
        canStop={actions.canStop}
        hasActiveRun={actions.hasActiveRun}
        isPausePending={actions.isPausePending}
        isStopPending={actions.isStopPending}
        isSyncPending={actions.isSyncPending}
        onRefresh={() => {
          void detailQuery.refetch();
          if (isWebhookStream) actions.invalidateEntityInboundEvents();
          else void runsQuery.refetch();
          actions.invalidateEntityRecords();
        }}
        onTogglePaused={actions.handleTogglePaused}
        onStopSync={() => void actions.handleStopSync()}
        onSyncNow={() => void actions.handleSyncNow()}
        onNavigate={onNavigate}
      />

      <ApiProblemBanner
        problem={detailQuery.problem ?? actions.mutationProblem}
        onRetry={() => {
          if (detailQuery.problem) void detailQuery.refetch();
          else actions.resetMutations();
        }}
      />

      {detailQuery.data && !entity ? (
        <div className="flex min-h-56 flex-col items-center justify-center rounded-lg border border-dashed border-border bg-muted/15 p-8 text-center">
          <h3 className="text-sm font-semibold text-foreground">Entity Not Found</h3>
          <Button
            type="button"
            variant="outline"
            size="sm"
            className="mt-4"
            onClick={() =>
              onNavigate({ to: '/connections/$connectionId', connectionId, tab: 'entities' })
            }
          >
            Back to Connection
          </Button>
        </div>
      ) : entity ? (
        <Tabs
          key={entityId}
          value={
            isWebhookStream && activeTab === 'runs'
              ? 'events'
              : !isWebhookStream && (activeTab === 'events' || activeTab === 'quarantine')
                ? 'runs'
                : activeTab
          }
          onValueChange={(value) =>
            setActiveTab(VALID_ENTITY_TABS.has(value) ? (value as EntityDetailTab) : 'data')
          }
        >
          <EntityDetailTabBar
            isWebhookStream={isWebhookStream}
            entityTotalCount={entityTotalCount}
            runsCount={runs.length}
            inboundEventsTotal={inboundEventsTotal}
            quarantinedEventsTotal={quarantinedEventsTotal}
            schemaFieldCount={parsedSchema.fields.length}
          />

          <TabsContent value="data" className="mt-5">
            <EntityDataTab
              connectionId={connectionId}
              entity={entity}
              schemaPrimaryKey={parsedSchema.primaryKey}
              onUnfilteredTotalChange={setUnfilteredRecordsTotal}
              onNavigate={onNavigate}
            />
          </TabsContent>

          {isWebhookStream ? (
            <>
              <TabsContent value="events" className="mt-5">
                <EntityInboundEventsTab
                  connectionId={connectionId}
                  entity={entity}
                  onNavigate={onNavigate}
                />
              </TabsContent>
              <TabsContent value="quarantine" className="mt-5">
                <EntityQuarantineTab
                  connectionId={connectionId}
                  entity={entity}
                  onNavigate={onNavigate}
                />
              </TabsContent>
            </>
          ) : (
            <TabsContent value="runs" className="mt-5">
              <EntityRunsTab
                entity={entity}
                runs={runs}
                isLoading={runsQuery.isLoading}
                problem={runsQuery.problem}
                canOperate={canOperate}
                isStopPending={actions.isStopPending}
                isSyncPending={actions.isSyncPending}
                onRetryFetch={() => void runsQuery.refetch()}
                onStopSync={actions.handleStopSync}
                onSyncNow={actions.handleSyncNow}
                onNavigate={onNavigate}
              />
            </TabsContent>
          )}

          <TabsContent value="schema" className="mt-5">
            <EntitySchemaTab
              entity={entity}
              primaryKey={parsedSchema.primaryKey}
              cursorField={parsedSchema.cursorField}
              fields={parsedSchema.fields}
            />
          </TabsContent>

          <TabsContent
            value="settings"
            forceMount
            hidden={activeTab !== 'settings'}
            className="mt-5 data-[state=inactive]:hidden"
          >
            <EntitySettingsTab
              connectionId={connectionId}
              entity={entity}
              canOperate={canOperate}
              canAdmin={canAdmin}
              hasActiveRun={actions.hasActiveRun}
              isSyncPending={actions.isSyncPending}
              onSyncFullRefresh={() => actions.handleSyncNow(SyncStrategy.FULL_REFRESH)}
              onDetailMutated={() => void detailQuery.refetch()}
              onNavigate={onNavigate}
            />
          </TabsContent>
        </Tabs>
      ) : null}
    </div>
  );
}

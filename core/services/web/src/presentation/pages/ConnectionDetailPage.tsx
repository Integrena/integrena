import {
  Button,
  PageHeader,
  Skeleton,
  StatusBadge,
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import { CheckCircle2, FolderSearch, Loader2, Radio, Webhook } from 'lucide-react';
import React, { useEffect, useState } from 'react';
import { useConnectionDetail, useOperatorSession, useTestConnection } from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  ResourceInspectionKind,
} from '../../domain';
import { ConnectionWebhooksTab } from '../components/connections/ConnectionWebhooksTab';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  type ConnectionDetailTab,
  ConnectorIcon,
  resolveConnectionStatusBadge,
} from '../shared';
import { ConnectionEntitiesTab } from './connections/ConnectionEntitiesTab';
import { ConnectionPathsTab } from './connections/ConnectionPathsTab';
import { ConnectionSettingsTab } from './connections/ConnectionSettingsTab';
import { ConnectionTopicsTab } from './connections/ConnectionTopicsTab';

export interface ConnectionDetailPageProps {
  readonly connectionId: string;
  readonly initialTab?: ConnectionDetailTab;
  readonly onNavigate: CockpitNavigateFn;
}

function parseTabValue(raw: string): ConnectionDetailTab {
  if (raw === 'entities' || raw === 'webhooks' || raw === 'topics' || raw === 'paths') {
    return raw;
  }
  return 'connection';
}

export function ConnectionDetailPage({
  connectionId,
  initialTab = 'connection',
  onNavigate,
}: ConnectionDetailPageProps): React.JSX.Element {
  const [activeTab, setActiveTab] = useState<ConnectionDetailTab>(initialTab);

  useEffect(() => {
    setActiveTab(initialTab);
  }, [initialTab]);

  const handleTabChange = (nextTab: ConnectionDetailTab): void => {
    setActiveTab(nextTab);
    onNavigate({ to: '/connections/$connectionId', connectionId, tab: nextTab });
  };

  const detailQuery = useConnectionDetail(connectionId);
  const testMutation = useTestConnection();
  const session = useOperatorSession();
  const canOperate = canOperateCockpit(session.capabilities);
  const canAdmin = canExecuteReplay(session.capabilities);

  if (detailQuery.isLoading) {
    return (
      <div className="space-y-4">
        <Skeleton className="h-12 rounded-lg" />
        <Skeleton className="h-64 rounded-lg" />
      </div>
    );
  }

  const detail = detailQuery.data;
  const conn = detail?.connection;
  const capabilities = detail?.capabilities;
  const entities = detail?.entities ?? [];
  const recentRuns = detail?.recentRuns ?? [];
  const health = detail?.health ?? null;
  const connBadge = conn
    ? resolveConnectionStatusBadge(conn.status, conn.lastTestStatus)
    : null;

  const inspectionTabs = new Set(capabilities?.inspectionTabs ?? []);
  const showEntitiesTab = inspectionTabs.has(ResourceInspectionKind.ENTITIES);
  const showWebhooksTab = inspectionTabs.has(ResourceInspectionKind.WEBHOOKS);
  const showTopicsTab = inspectionTabs.has(ResourceInspectionKind.TOPICS);
  const showPathsTab = inspectionTabs.has(ResourceInspectionKind.PATHS);

  const isTabAvailable = (tab: ConnectionDetailTab): boolean => {
    if (tab === 'connection') return true;
    if (tab === 'entities') return showEntitiesTab;
    if (tab === 'webhooks') return showWebhooksTab;
    if (tab === 'topics') return showTopicsTab;
    if (tab === 'paths') return showPathsTab;
    return false;
  };
  const effectiveTab: ConnectionDetailTab = isTabAvailable(activeTab) ? activeTab : 'connection';
  const testProblem = testMutation.data && !testMutation.data.ok ? testMutation.data.error : null;

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex items-center gap-2.5">
            {conn ? (
              <ConnectorIcon connectorType={conn.vendor} label={conn.name} size="sm" />
            ) : null}
            <span>{conn ? conn.name : `Connection ${connectionId}`}</span>
            {connBadge ? <StatusBadge label={connBadge.label} tone={connBadge.tone} /> : null}
          </span>
        }
        backButton={{
          label: 'Back to Connections',
          onClick: () => onNavigate({ to: '/connections', tab: 'active' }),
        }}
        actions={
          conn && canOperate ? (
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={testMutation.isPending}
              onClick={() => {
                testMutation.reset();
                testMutation.mutate(connectionId);
              }}
              className="gap-1.5"
            >
              {testMutation.isPending ? (
                <Loader2 aria-hidden="true" className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <CheckCircle2 aria-hidden="true" className="h-3.5 w-3.5" />
              )}
              <span>Test Connection</span>
            </Button>
          ) : undefined
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem ?? testProblem}
        onRetry={() => {
          if (detailQuery.problem) void detailQuery.refetch();
          else testMutation.reset();
        }}
      />

      {detail && conn && capabilities ? (
        <Tabs
          value={effectiveTab}
          onValueChange={(value) => handleTabChange(parseTabValue(value))}
        >
          <TabsList variant="underline">
            <TabsTrigger value="connection" variant="underline">
              Connection
            </TabsTrigger>
            {showEntitiesTab ? (
              <TabsTrigger value="entities" variant="underline">
                Entities ({entities.length})
              </TabsTrigger>
            ) : null}
            {showTopicsTab ? (
              <TabsTrigger value="topics" variant="underline" className="gap-1.5">
                <Radio aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Topics</span>
              </TabsTrigger>
            ) : null}
            {showPathsTab ? (
              <TabsTrigger value="paths" variant="underline" className="gap-1.5">
                <FolderSearch aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Paths</span>
              </TabsTrigger>
            ) : null}
            {showWebhooksTab ? (
              <TabsTrigger value="webhooks" variant="underline" className="gap-1.5">
                <Webhook aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Webhooks</span>
              </TabsTrigger>
            ) : null}
          </TabsList>

          <TabsContent
            value="connection"
            forceMount
            hidden={effectiveTab !== 'connection'}
            className="mt-5 data-[state=inactive]:hidden"
          >
            <ConnectionSettingsTab
              conn={conn}
              health={health}
              canOperate={canOperate}
              canAdmin={canAdmin}
              onNavigate={onNavigate}
            />
          </TabsContent>

          {showEntitiesTab ? (
            <TabsContent value="entities" className="mt-5">
              <ConnectionEntitiesTab
                conn={conn}
                capabilities={capabilities}
                entities={entities}
                recentRuns={recentRuns}
                isFetching={detailQuery.isFetching}
                canOperate={canOperate}
                canAdmin={canAdmin}
                onRefresh={() => void detailQuery.refetch()}
                onNavigate={onNavigate}
              />
            </TabsContent>
          ) : null}

          {showTopicsTab ? (
            <TabsContent value="topics" className="mt-5">
              <ConnectionTopicsTab conn={conn} canOperate={canOperate} />
            </TabsContent>
          ) : null}

          {showPathsTab ? (
            <TabsContent value="paths" className="mt-5">
              <ConnectionPathsTab conn={conn} canOperate={canOperate} />
            </TabsContent>
          ) : null}

          {showWebhooksTab ? (
            <TabsContent value="webhooks" className="mt-5 space-y-6">
              <ConnectionWebhooksTab
                connectionId={conn.id}
                connectionSlug={conn.slug}
                connectionName={conn.name}
                entities={entities}
                canOperate={canOperate}
                canAdmin={canAdmin}
              />
            </TabsContent>
          ) : null}
        </Tabs>
      ) : null}
    </div>
  );
}

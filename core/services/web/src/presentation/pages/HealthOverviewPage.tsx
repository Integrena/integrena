import { Button, PageHeader, Skeleton, StatCard } from '@integrena/ui';
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  Gauge,
  Link2,
  RefreshCw,
  Workflow,
} from 'lucide-react';
import React from 'react';
import { useHealthOverview, useWorkflows } from '../../application';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatInteger,
  formatPercentage,
} from '../shared';
import { HealthQuickSearchCard } from './health/HealthQuickSearchCard';
import { PlatformTrafficCard } from './health/PlatformTrafficCard';
import { RecentActivitySection } from './health/RecentActivitySection';

export interface HealthOverviewPageProps {
  readonly onNavigate: CockpitNavigateFn;
}

export function HealthOverviewPage({ onNavigate }: HealthOverviewPageProps): React.JSX.Element {
  const healthQuery = useHealthOverview();
  const workflowsQuery = useWorkflows({ pageSize: 8 });
  const overview = healthQuery.data;
  const isRefreshing = healthQuery.isFetching || workflowsQuery.isFetching;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Dashboard"
        actions={
          <>
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isRefreshing}
              onClick={() => {
                void healthQuery.refetch();
                void workflowsQuery.refetch();
              }}
              className="h-8 gap-1.5 text-xs"
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${isRefreshing ? 'animate-spin' : ''}`}
              />
              <span>Refresh</span>
            </Button>
            <Button
              type="button"
              size="sm"
              onClick={() => onNavigate({ to: '/explorer' })}
              className="h-8 gap-1.5 text-xs"
            >
              <span>Data Explorer</span>
              <ArrowRight aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          </>
        }
      />

      <HealthQuickSearchCard onNavigate={onNavigate} />

      <ApiProblemBanner
        problem={healthQuery.problem}
        onRetry={() => void healthQuery.refetch()}
        titlePrefix="Health Telemetry Failed"
      />

      {healthQuery.isLoading ? (
        <div className="space-y-4">
          <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
            {Array.from({ length: 4 }, (_, idx) => (
              <Skeleton key={idx} className="h-24 rounded-lg" />
            ))}
          </div>
          <Skeleton className="h-36 rounded-lg" />
        </div>
      ) : overview ? (
        <>
          <section aria-label="Summary" className="space-y-3">
            <h2 className="text-base font-semibold tracking-tight text-foreground">Summary</h2>
            <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
              <StatCard
                title="Delivery Success (24h)"
                value={formatPercentage(overview.deliverySuccessRatePct)}
                subtitle={`${formatInteger(overview.deliveriesSucceeded24h)} delivered / ${formatInteger(overview.deliveriesFailed24h)} failed`}
                tone={
                  overview.deliverySuccessRatePct !== null &&
                  overview.deliverySuccessRatePct >= 99
                    ? 'healthy'
                    : overview.deliverySuccessRatePct !== null &&
                        overview.deliverySuccessRatePct < 95
                      ? 'warning'
                      : 'default'
                }
                icon={<Activity aria-hidden="true" />}
                onClick={() => onNavigate({ to: '/workflows' })}
              />
              <StatCard
                title="Active Workflows"
                value={formatInteger(overview.activeWorkflows)}
                subtitle={`${formatInteger(overview.failedWorkflows24h)} failed (24h)`}
                tone={overview.failedWorkflows24h > 0 ? 'warning' : 'healthy'}
                icon={<Workflow aria-hidden="true" />}
                onClick={() => onNavigate({ to: '/workflows' })}
              />
              <StatCard
                title="Quarantined Events (24h)"
                value={formatInteger(overview.quarantinedEvents24h)}
                subtitle={`${formatInteger(overview.inboundEvents24h)} inbound total`}
                tone={overview.quarantinedEvents24h > 0 ? 'warning' : 'healthy'}
                icon={<AlertTriangle aria-hidden="true" />}
                onClick={() => onNavigate({ to: '/quarantine' })}
              />
              <StatCard
                title="Active Connections"
                value={formatInteger(overview.activeConnections)}
                subtitle={`${formatInteger(overview.unhealthyConnections)} unhealthy · ${formatInteger(overview.waitingCorrelations)} waiting`}
                tone={overview.unhealthyConnections > 0 ? 'critical' : 'healthy'}
                icon={<Link2 aria-hidden="true" />}
                onClick={() => onNavigate({ to: '/connections' })}
              />
            </div>
          </section>

          {overview.extraKpis.length > 0 ? (
            <section aria-label="Solution KPIs" className="space-y-3">
              <h2 className="text-base font-semibold tracking-tight text-foreground">
                Solution KPIs
              </h2>
              <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
                {overview.extraKpis.map((card) => (
                  <StatCard
                    key={card.key}
                    title={card.label}
                    value={formatInteger(card.value)}
                    subtitle={`Entity: ${card.entityKey}`}
                    tone={card.severityExceeded ? 'warning' : 'healthy'}
                    icon={<Gauge aria-hidden="true" />}
                    onClick={() =>
                      onNavigate({ to: '/explorer', entityKey: card.entityKey })
                    }
                  />
                ))}
              </div>
            </section>
          ) : null}

          <PlatformTrafficCard overview={overview} />
        </>
      ) : null}

      <RecentActivitySection
        workflows={workflowsQuery.data?.items ?? []}
        isLoading={workflowsQuery.isLoading}
        problem={workflowsQuery.problem}
        onRetry={() => void workflowsQuery.refetch()}
        onNavigate={onNavigate}
      />
    </div>
  );
}

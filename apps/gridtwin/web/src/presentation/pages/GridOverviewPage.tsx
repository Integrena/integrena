/** Page 1: Live Utility Overview KPIs + interactive Electrical Topology Inspector. */

import { Activity, AlertTriangle, Flame, RefreshCw, Zap } from 'lucide-react';
import {
  Button,
  PageEmptyState,
  PageErrorBanner,
  PageHeader,
  PageLoadingSkeleton,
  StatCard,
} from '@integrena/ui';
import { useTwinOverview, useTwinTopology } from '@/application/use-twin-queries';
import { describeTwinError } from '@/ports/twin-client';
import { TopologyInspectorCard } from '@/presentation/components/TopologyInspectorCard';

export function GridOverviewPage() {
  const overviewQuery = useTwinOverview();
  const topologyQuery = useTwinTopology(50);

  if (overviewQuery.isLoading || topologyQuery.isLoading) {
    return <PageLoadingSkeleton label="Loading grid overview and topology" />;
  }
  if (overviewQuery.isError) {
    const err = describeTwinError(overviewQuery.error);
    return (
      <PageErrorBanner
        title="GridTwin Control Plane Error"
        message={err.message}
        remediationHint={err.remediationHint}
        onRetry={() => {
          void overviewQuery.refetch();
          void topologyQuery.refetch();
        }}
      />
    );
  }
  if (topologyQuery.isError) {
    const err = describeTwinError(topologyQuery.error);
    return (
      <PageErrorBanner
        title="GridTwin Control Plane Error"
        message={err.message}
        remediationHint={err.remediationHint}
        onRetry={() => {
          void topologyQuery.refetch();
        }}
      />
    );
  }

  const overview = overviewQuery.data;
  const topology = topologyQuery.data;
  if (!overview || !topology) {
    return (
      <PageEmptyState
        title="No utility snapshot available"
        description="GridTwin did not return an overview for the selected utility namespace."
      />
    );
  }

  const activeOutages = overview.assets.metersFaulted + overview.assets.metersOpenRemote;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Grid Overview"
        description={`Namespace "${overview.utilityId}" · Scale ${overview.scale} · Seed ${overview.seed} · SAIDI ${overview.reliability.saidiMinutes.toFixed(2)}m`}
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => {
              void overviewQuery.refetch();
              void topologyQuery.refetch();
            }}
          >
            <RefreshCw aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
            Refresh
          </Button>
        }
      />

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <StatCard
          title="Substation Load"
          value={`${overview.powerFlow.totalMw.toFixed(3)} MW`}
          subtitle={`${overview.assets.substations} substations · ${overview.assets.feeders} feeders`}
          icon={<Zap aria-hidden="true" />}
          tone="default"
        />
        <StatCard
          title="Energized Meters"
          value={`${overview.assets.metersEnergized} / ${overview.assets.metersTotal}`}
          subtitle={`${overview.assets.metersSilentComms} silent comms`}
          icon={<Activity aria-hidden="true" />}
          tone={overview.assets.metersSilentComms > 0 ? 'warning' : 'healthy'}
        />
        <StatCard
          title="De-Energized / Open"
          value={activeOutages}
          subtitle={`${overview.assets.metersFaulted} faulted · ${overview.assets.metersOpenRemote} remote open`}
          icon={<AlertTriangle aria-hidden="true" />}
          tone={activeOutages > 0 ? 'critical' : 'healthy'}
        />
        <StatCard
          title="Planted Theft (15m)"
          value={`${overview.powerFlow.plantedTheftKwh.toFixed(3)} kWh`}
          subtitle={`${overview.assets.metersWithTheft} bypassed meters`}
          icon={<Flame aria-hidden="true" />}
          tone={overview.assets.metersWithTheft > 0 ? 'warning' : 'default'}
        />
      </div>

      <TopologyInspectorCard topology={topology} />
    </div>
  );
}

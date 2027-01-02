/** Utility Systems page: 10 isolated systems Load × Health matrix using @integrena/ui DataTable. */

import { RefreshCw } from 'lucide-react';
import * as React from 'react';
import { toast } from 'sonner';
import {
  Button,
  DataTable,
  PageEmptyState,
  PageErrorBanner,
  PageHeader,
  PageLoadingSkeleton,
} from '@integrena/ui';
import { useTwinComponents, useTwinMutations } from '@/application/use-twin-queries';
import { describeTwinError, formatTwinError } from '@/ports/twin-client';
import { buildUtilitySystemColumns } from '@/presentation/components/systems-columns';

export function UtilitySystemsPage() {
  const componentsQuery = useTwinComponents();
  const { configureComponent, tickComponent } = useTwinMutations();
  const [search, setSearch] = React.useState('');

  const components = componentsQuery.data ?? [];
  const filteredComponents = React.useMemo(() => {
    const q = search.trim().toLowerCase();
    if (!q) return components;
    return components.filter(
      (c) =>
        c.componentId.toLowerCase().includes(q) ||
        c.kind.toLowerCase().includes(q) ||
        c.mountPath.toLowerCase().includes(q) ||
        c.healthProfile.toLowerCase().includes(q),
    );
  }, [components, search]);

  const columns = React.useMemo(
    () =>
      buildUtilitySystemColumns({
        isTickPending: tickComponent.isPending,
        onChangeLoad: (componentId, loadProfile) =>
          configureComponent.mutate(
            { componentId, loadProfile },
            {
              onSuccess: () => toast.success(`${componentId} load → ${loadProfile}`),
              onError: (err) => toast.error(formatTwinError(err)),
            },
          ),
        onChangeHealth: (componentId, healthProfile) =>
          configureComponent.mutate(
            { componentId, healthProfile },
            {
              onSuccess: () => toast.success(`${componentId} health → ${healthProfile}`),
              onError: (err) => toast.error(formatTwinError(err)),
            },
          ),
        onTick: (componentId) =>
          tickComponent.mutate(componentId, {
            onSuccess: () => toast.info(`Ticked ${componentId}`),
            onError: (err) => toast.error(formatTwinError(err)),
          }),
      }),
    [configureComponent, tickComponent],
  );

  if (componentsQuery.isLoading) {
    return <PageLoadingSkeleton label="Loading 10 utility systems" />;
  }
  if (componentsQuery.isError) {
    const err = describeTwinError(componentsQuery.error);
    return (
      <PageErrorBanner
        title="GridTwin Control Plane Error"
        message={err.message}
        remediationHint={err.remediationHint}
        onRetry={() => {
          void componentsQuery.refetch();
        }}
      />
    );
  }
  if (components.length === 0) {
    return (
      <PageEmptyState
        title="No utility systems mounted"
        description="GridTwin did not report any mounted utility system facades."
      />
    );
  }

  return (
    <div className="space-y-6">
      <PageHeader
        title="Utility Systems"
        description="Control LoadProfile × HealthProfile fault injection and manual emission ticks across all 10 virtual utility systems."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => {
              void componentsQuery.refetch();
            }}
          >
            <RefreshCw aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
            Refresh
          </Button>
        }
      />

      {configureComponent.isError ? (
        <PageErrorBanner
          title="Component Update Failed"
          {...describeTwinError(configureComponent.error)}
        />
      ) : null}

      <DataTable
        variant="grid"
        maxHeight="none"
        data={filteredComponents}
        totalUnfilteredCount={components.length}
        columns={columns}
        getRowId={(comp) => comp.componentId}
        ariaLabel="Mounted utility systems"
        emptyTitle="No utility systems found"
        searchValue={search}
        onSearchChange={setSearch}
        searchPlaceholder="Search system ID, kind, or mount path..."
        searchAriaLabel="Search utility systems"
        hasActiveFilters={search.trim().length > 0}
        onClearFilters={() => setSearch('')}
        filterResetKey={search}
      />
    </div>
  );
}

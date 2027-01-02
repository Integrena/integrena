/** Verification Ledger & Trace-Primary Reconciliation view using @integrena/ui DataTable. */

import { CheckCircle2, Gauge, Link2, RefreshCw, ShieldAlert } from 'lucide-react';
import * as React from 'react';
import { toast } from 'sonner';
import {
  Button,
  DataTable,
  PageErrorBanner,
  PageHeader,
  PageLoadingSkeleton,
  StatCard,
  Tabs,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import {
  useTwinMutations,
  useTwinReconcile,
  useTwinVerification,
} from '@/application/use-twin-queries';
import { categoryLabel, SCENARIO_CATEGORIES, type ScenarioCategory } from '@/domain/twin-models';
import { describeTwinError, formatTwinError } from '@/ports/twin-client';
import { buildVerificationColumns } from '@/presentation/components/verification-columns';

type FilterCategory = 'ALL' | ScenarioCategory;

export function VerificationPage() {
  const [category, setCategory] = React.useState<FilterCategory>('ALL');
  const [activeOnly, setActiveOnly] = React.useState(false);
  const [search, setSearch] = React.useState('');

  const ledgerQuery = useTwinVerification({
    category: category === 'ALL' ? undefined : category,
    activeOnly,
  });
  const reconcileQuery = useTwinReconcile();
  const { clearScenario } = useTwinMutations();

  const records = ledgerQuery.data?.records ?? [];
  const filteredRecords = React.useMemo(() => {
    const q = search.trim().toLowerCase();
    if (!q) return records;
    return records.filter(
      (r) =>
        r.scenarioRunId.toLowerCase().includes(q) ||
        r.rootCauseCode.toLowerCase().includes(q) ||
        r.expectedActionKind.toLowerCase().includes(q) ||
        r.notes.toLowerCase().includes(q),
    );
  }, [records, search]);

  const columns = React.useMemo(
    () =>
      buildVerificationColumns({
        isClearPending: clearScenario.isPending,
        onClear: (scenarioRunId) =>
          clearScenario.mutate(scenarioRunId, {
            onSuccess: () => toast.info(`Cleared ${scenarioRunId}`),
            onError: (err) => toast.error(formatTwinError(err)),
          }),
      }),
    [clearScenario],
  );

  if (ledgerQuery.isLoading || reconcileQuery.isLoading) {
    return <PageLoadingSkeleton label="Loading verification outcomes and trace reconciliation" />;
  }
  if (ledgerQuery.isError) {
    const err = describeTwinError(ledgerQuery.error);
    return (
      <PageErrorBanner
        title="GridTwin Control Plane Error"
        message={err.message}
        remediationHint={err.remediationHint}
        onRetry={() => {
          void ledgerQuery.refetch();
        }}
      />
    );
  }
  if (reconcileQuery.isError) {
    const err = describeTwinError(reconcileQuery.error);
    return (
      <PageErrorBanner
        title="GridTwin Control Plane Error"
        message={err.message}
        remediationHint={err.remediationHint}
        onRetry={() => {
          void reconcileQuery.refetch();
        }}
      />
    );
  }

  const ledger = ledgerQuery.data;
  const reconcile = reconcileQuery.data;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Verification"
        description="Deterministic verification outcomes paired with Trace-Primary correlation & idempotency reconciliation."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => {
              void ledgerQuery.refetch();
              void reconcileQuery.refetch();
            }}
          >
            <RefreshCw aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
            Refresh
          </Button>
        }
      />

      {reconcile ? (
        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
          <StatCard
            title="Correlation Chain"
            value={`${reconcile.correlationChainMatchedPct.toFixed(1)}%`}
            subtitle={`${reconcile.matchedCorrelationCount} / ${reconcile.emittedCount} matched`}
            icon={<Link2 aria-hidden="true" />}
            tone={reconcile.correlationChainMatchedPct >= 99.9 ? 'healthy' : 'warning'}
          />
          <StatCard
            title="Trace Propagation"
            value={`${reconcile.tracePropagationPct.toFixed(1)}%`}
            subtitle={`${reconcile.tracePropagatedCount} ig_trc_* verified`}
            icon={<CheckCircle2 aria-hidden="true" />}
            tone={reconcile.tracePropagationPct >= 99.9 ? 'healthy' : 'warning'}
          />
          <StatCard
            title="Duplicate Side Effects"
            value={reconcile.duplicateSideEffects}
            subtitle="Idempotency-Key enforcement"
            icon={<ShieldAlert aria-hidden="true" />}
            tone={reconcile.duplicateSideEffects === 0 ? 'healthy' : 'critical'}
          />
          <StatCard
            title="p95 Latency"
            value={`${reconcile.p95LatencyMs.toFixed(1)} ms`}
            subtitle={reconcile.slaWithinBudget ? 'Within < 5000ms SLA' : 'SLA Breached'}
            icon={<Gauge aria-hidden="true" />}
            tone={reconcile.slaWithinBudget ? 'healthy' : 'critical'}
          />
        </div>
      ) : null}

      <div className="flex flex-wrap items-center justify-between gap-3">
        <Tabs value={category} onValueChange={(v) => setCategory(v as FilterCategory)}>
          <TabsList>
            <TabsTrigger value="ALL">All</TabsTrigger>
            {SCENARIO_CATEGORIES.map((cat) => (
              <TabsTrigger key={cat} value={cat}>
                {categoryLabel(cat)}
              </TabsTrigger>
            ))}
          </TabsList>
        </Tabs>

        <Button
          type="button"
          size="sm"
          variant={activeOnly ? 'default' : 'outline'}
          aria-pressed={activeOnly}
          onClick={() => setActiveOnly((prev) => !prev)}
        >
          Active Only ({ledger?.activeCount ?? 0})
        </Button>
      </div>

      <DataTable
        variant="grid"
        maxHeight="none"
        data={filteredRecords}
        totalUnfilteredCount={records.length}
        columns={columns}
        getRowId={(rec) => rec.scenarioRunId}
        ariaLabel="Verification expected outcomes"
        emptyTitle="No verification records match this filter"
        emptyDescription="Trigger a scenario from the Scenario Launcher to log a deterministic fault verification record."
        searchValue={search}
        onSearchChange={setSearch}
        searchPlaceholder="Search run ID, root cause, or action..."
        searchAriaLabel="Search verification outcomes"
        hasActiveFilters={search.trim().length > 0 || category !== 'ALL' || activeOnly}
        onClearFilters={() => {
          setSearch('');
          setCategory('ALL');
          setActiveOnly(false);
        }}
        filterResetKey={`${category}:${activeOnly}:${search}`}
      />
    </div>
  );
}

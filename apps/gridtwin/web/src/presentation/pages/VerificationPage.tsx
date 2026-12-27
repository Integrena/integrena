/** Page 5: Ground-Truth Eval Oracle Ledger + Trace-Primary Correlation & Idempotency Reconciliation. */

import { CheckCircle2, Gauge, Link2, RefreshCw, ShieldAlert, XCircle } from 'lucide-react';
import * as React from 'react';
import { toast } from 'sonner';
import {
  Badge,
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  PageHeader,
  StatCard,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
  Tabs,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import {
  useTwinVerification,
  useTwinMutations,
  useTwinReconcile,
} from '@/application/use-twin-queries';
import {
  categoryLabel,
  SCENARIO_CATEGORIES,
  type ScenarioCategory,
} from '@/domain/twin-models';
import { formatTwinError } from '@/ports/twin-client';
import {
  EmptyState,
  ErrorBanner,
  LoadingView,
} from '@/presentation/components/StateViews';

type FilterCategory = 'ALL' | ScenarioCategory;

export function VerificationPage() {
  const [category, setCategory] = React.useState<FilterCategory>('ALL');
  const [activeOnly, setActiveOnly] = React.useState(false);

  const ledgerQuery = useTwinVerification({
    category: category === 'ALL' ? undefined : category,
    activeOnly,
  });
  const reconcileQuery = useTwinReconcile();
  const { clearScenario } = useTwinMutations();

  if (ledgerQuery.isLoading || reconcileQuery.isLoading) {
    return <LoadingView label="Loading verification outcomes and trace reconciliation" />;
  }
  if (ledgerQuery.isError) {
    return (
      <ErrorBanner
        error={ledgerQuery.error}
        onRetry={() => {
          void ledgerQuery.refetch();
        }}
      />
    );
  }
  if (reconcileQuery.isError) {
    return (
      <ErrorBanner
        error={reconcileQuery.error}
        onRetry={() => {
          void reconcileQuery.refetch();
        }}
      />
    );
  }

  const ledger = ledgerQuery.data;
  const reconcile = reconcileQuery.data;
  const records = ledger?.records ?? [];

  return (
    <div className="space-y-6">
      <PageHeader
        title="Verification"
        description="Machine-verifiable AI Agent CI eval oracles paired with Trace-Primary correlation and idempotency verification."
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

      {records.length === 0 ? (
        <EmptyState
          title="No verification records match this filter"
          description="Trigger a scenario from the Scenario Launcher to log a deterministic fault oracle."
        />
      ) : (
        <Card>
          <CardHeader>
            <CardTitle>Expected Outcomes ({records.length})</CardTitle>
          </CardHeader>
          <CardContent>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Run ID</TableHead>
                  <TableHead>Scenario & Root Cause</TableHead>
                  <TableHead>Status</TableHead>
                  <TableHead>Expected / Forbidden Actions</TableHead>
                  <TableHead>Oracle</TableHead>
                  <TableHead className="text-right">Action</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {records.map((rec) => (
                  <TableRow key={rec.scenarioRunId}>
                    <TableCell className="font-mono text-xs">{rec.scenarioRunId}</TableCell>
                    <TableCell>
                      <div className="font-mono text-xs font-medium">{rec.rootCauseCode}</div>
                      <div className="text-xs text-muted-foreground">{rec.notes}</div>
                    </TableCell>
                    <TableCell>
                      <Badge variant={rec.status === 'ACTIVE' ? 'warning' : 'success'}>
                        {rec.status}
                      </Badge>
                    </TableCell>
                    <TableCell className="space-y-1 text-xs">
                      <div className="font-mono text-foreground">{rec.expectedActionKind}</div>
                      {rec.forbiddenActions.length > 0 ? (
                        <div className="font-mono text-destructive">
                          Forbidden: {rec.forbiddenActions.join(', ')}
                        </div>
                      ) : null}
                    </TableCell>
                    <TableCell className="font-mono text-xs tabular-nums">
                      {Object.entries(rec.quantitativeOracle)
                        .map(([k, v]) => `${k}=${v}`)
                        .join(', ')}
                    </TableCell>
                    <TableCell className="text-right">
                      {rec.status === 'ACTIVE' ? (
                        <Button
                          type="button"
                          size="sm"
                          variant="outline"
                          disabled={clearScenario.isPending}
                          onClick={() =>
                            clearScenario.mutate(rec.scenarioRunId, {
                              onSuccess: () => toast.info(`Cleared ${rec.scenarioRunId}`),
                              onError: (err) => toast.error(formatTwinError(err)),
                            })
                          }
                        >
                          <XCircle aria-hidden="true" className="mr-1 h-3.5 w-3.5" />
                          Clear
                        </Button>
                      ) : (
                        <span className="text-xs text-muted-foreground">Cleared</span>
                      )}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </CardContent>
        </Card>
      )}
    </div>
  );
}

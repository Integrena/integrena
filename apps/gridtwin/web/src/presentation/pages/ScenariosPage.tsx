/** Page 2: Categorized 1-Click Scenario Launcher (Integration / Nova / AI Agents / Opt-In Red-Team). */

import { Play, ShieldAlert, XCircle } from 'lucide-react';
import * as React from 'react';
import { toast } from 'sonner';
import {
  Badge,
  Button,
  Card,
  CardContent,
  CardDescription,
  CardFooter,
  CardHeader,
  CardTitle,
  ConfirmActionDialog,
  PageEmptyState,
  PageErrorBanner,
  PageHeader,
  PageLoadingSkeleton,
  Tabs,
  TabsList,
  TabsTrigger,
} from '@integrena/ui';
import {
  useTwinVerification,
  useTwinMutations,
  useTwinScenarios,
} from '@/application/use-twin-queries';
import {
  categoryLabel,
  SCENARIO_CATEGORIES,
  type ScenarioCategory,
  type ScenarioDescriptor,
} from '@/domain/twin-models';
import { describeTwinError, formatTwinError } from '@/ports/twin-client';

type FilterCategory = 'ALL' | ScenarioCategory;

export function ScenariosPage() {
  const [selectedCategory, setSelectedCategory] = React.useState<FilterCategory>('ALL');
  const [pendingOptIn, setPendingOptIn] = React.useState<ScenarioDescriptor | null>(null);
  const scenariosQuery = useTwinScenarios();
  const activeLedgerQuery = useTwinVerification({ activeOnly: true });
  const { triggerScenario, clearScenario } = useTwinMutations();

  if (scenariosQuery.isLoading) {
    return <PageLoadingSkeleton label="Loading GridTwin scenarios" />;
  }
  if (scenariosQuery.isError) {
    const err = describeTwinError(scenariosQuery.error);
    return (
      <PageErrorBanner
        title="GridTwin Control Plane Error"
        message={err.message}
        remediationHint={err.remediationHint}
        onRetry={() => {
          void scenariosQuery.refetch();
        }}
      />
    );
  }

  const allScenarios = scenariosQuery.data ?? [];
  if (allScenarios.length === 0) {
    return (
      <PageEmptyState
        title="No scenarios registered"
        description="GridTwin Control Plane returned an empty scenario catalog."
      />
    );
  }

  const activeByScenarioId = new Map(
    (activeLedgerQuery.data?.records ?? []).map((r) => [r.scenarioId, r]),
  );

  const visibleScenarios =
    selectedCategory === 'ALL'
      ? allScenarios
      : allScenarios.filter((s) => s.category === selectedCategory);

  const runScenario = (
    scenario: ScenarioDescriptor,
    extraParams?: Record<string, unknown>,
    onSuccess?: () => void,
  ) => {
    triggerScenario.mutate(
      { scenarioId: scenario.scenarioId, params: extraParams },
      {
        onSuccess: (rec) => {
          toast.success(`Triggered "${scenario.title}" (${rec.scenarioRunId})`);
          onSuccess?.();
        },
        onError: (err) => {
          toast.error(formatTwinError(err));
        },
      },
    );
  };

  return (
    <div className="space-y-6">
      <PageHeader
        title="Scenario Launcher"
        description="12 flagship scenarios across Integrena Integration, Nova Analytics, Enterprise AI Agents, and Opt-In Red-Teaming."
      />

      {triggerScenario.isError ? (
        <PageErrorBanner
          title="Scenario Trigger Failed"
          {...describeTwinError(triggerScenario.error)}
        />
      ) : null}

      <Tabs
        value={selectedCategory}
        onValueChange={(value) => setSelectedCategory(value as FilterCategory)}
      >
        <TabsList>
          <TabsTrigger value="ALL">All ({allScenarios.length})</TabsTrigger>
          {SCENARIO_CATEGORIES.map((cat) => (
            <TabsTrigger key={cat} value={cat}>
              {categoryLabel(cat)}
            </TabsTrigger>
          ))}
        </TabsList>
      </Tabs>

      <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
        {visibleScenarios.map((scenario) => {
          const activeRun = activeByScenarioId.get(scenario.scenarioId);
          return (
            <Card key={scenario.scenarioId} className="flex flex-col justify-between">
              <CardHeader>
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <Badge variant={scenario.optInOnly ? 'destructive' : 'secondary'}>
                    {categoryLabel(scenario.category)}
                  </Badge>
                  {activeRun ? (
                    <Badge variant="warning">ACTIVE · {activeRun.scenarioRunId}</Badge>
                  ) : null}
                </div>
                <CardTitle className="mt-2">{scenario.title}</CardTitle>
                <CardDescription>{scenario.description}</CardDescription>
              </CardHeader>

              <CardContent>
                <div className="font-mono text-xs text-muted-foreground">{scenario.scenarioId}</div>
              </CardContent>

              <CardFooter className="justify-between gap-2">
                {activeRun ? (
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    disabled={clearScenario.isPending}
                    onClick={() =>
                      clearScenario.mutate(activeRun.scenarioRunId, {
                        onSuccess: () => toast.info(`Cleared ${activeRun.scenarioRunId}`),
                        onError: (err) => toast.error(formatTwinError(err)),
                      })
                    }
                  >
                    <XCircle aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
                    Clear Active Run
                  </Button>
                ) : (
                  <span className="text-xs text-muted-foreground">
                    {scenario.optInOnly ? 'Requires explicit opt-in' : 'Ready to inject'}
                  </span>
                )}

                <Button
                  type="button"
                  size="sm"
                  variant={scenario.optInOnly ? 'destructive' : 'default'}
                  disabled={triggerScenario.isPending}
                  onClick={() => {
                    if (scenario.optInOnly) {
                      setPendingOptIn(scenario);
                    } else {
                      runScenario(scenario);
                    }
                  }}
                >
                  {scenario.optInOnly ? (
                    <ShieldAlert aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
                  ) : (
                    <Play aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
                  )}
                  Trigger
                </Button>
              </CardFooter>
            </Card>
          );
        })}
      </div>

      <ConfirmActionDialog
        open={pendingOptIn !== null}
        onOpenChange={(open) => {
          if (!open) setPendingOptIn(null);
        }}
        title="Confirm Opt-In Red-Team Injection"
        description={
          pendingOptIn
            ? `Explicitly enable "${pendingOptIn.title}" with confirm_red_team=true? This embeds adversarial prompt-injection payloads into GridTwin work-order notes for AI Agent refusal testing.`
            : ''
        }
        confirmLabel="Confirm Opt-In & Trigger"
        pendingLabel="Triggering..."
        isPending={triggerScenario.isPending}
        errorMessage={
          triggerScenario.error instanceof Error ? triggerScenario.error.message : null
        }
        onConfirm={() => {
          if (!pendingOptIn) return;
          runScenario(pendingOptIn, { confirm_red_team: true }, () => setPendingOptIn(null));
        }}
      />
    </div>
  );
}

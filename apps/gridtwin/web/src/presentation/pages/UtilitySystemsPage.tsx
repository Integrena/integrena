/** Page 3: All 10 Utility Systems Load x Health Chaos Matrix + manual Tick controls. */

import { Play, RefreshCw } from 'lucide-react';
import { toast } from 'sonner';
import {
  Badge,
  Button,
  Card,
  CardContent,
  CardHeader,
  CardTitle,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@integrena/ui';
import { useTwinComponents, useTwinMutations } from '@/application/use-twin-queries';
import {
  HEALTH_PROFILES,
  healthBadgeVariant,
  LOAD_PROFILES,
  type HealthProfile,
  type LoadProfile,
} from '@/domain/twin-models';
import { formatTwinError } from '@/ports/twin-client';
import {
  EmptyState,
  ErrorBanner,
  LoadingView,
} from '@/presentation/components/StateViews';

export function UtilitySystemsPage() {
  const componentsQuery = useTwinComponents();
  const { configureComponent, tickComponent } = useTwinMutations();

  if (componentsQuery.isLoading) {
    return <LoadingView label="Loading 10 utility systems" />;
  }
  if (componentsQuery.isError) {
    return (
      <ErrorBanner
        error={componentsQuery.error}
        onRetry={() => {
          void componentsQuery.refetch();
        }}
      />
    );
  }

  const components = componentsQuery.data ?? [];
  if (components.length === 0) {
    return (
      <EmptyState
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
        <ErrorBanner title="Component Update Failed" error={configureComponent.error} />
      ) : null}

      <Card>
        <CardHeader>
          <CardTitle>Mounted Utility Systems ({components.length})</CardTitle>
        </CardHeader>
        <CardContent>
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>System</TableHead>
                <TableHead>Mount Path</TableHead>
                <TableHead>Load Profile</TableHead>
                <TableHead>Health Profile</TableHead>
                <TableHead>Emitted / Received</TableHead>
                <TableHead>Errors</TableHead>
                <TableHead className="text-right">Tick</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {components.map((comp) => (
                <TableRow key={comp.componentId}>
                  <TableCell>
                    <div className="font-mono text-xs font-medium text-foreground">
                      {comp.componentId}
                    </div>
                    <div className="text-xs text-muted-foreground">{comp.kind}</div>
                  </TableCell>
                  <TableCell className="font-mono text-xs text-muted-foreground">
                    {comp.mountPath}
                  </TableCell>
                  <TableCell>
                    <Select
                      value={comp.loadProfile}
                      onValueChange={(value) =>
                        configureComponent.mutate(
                          { componentId: comp.componentId, loadProfile: value as LoadProfile },
                          {
                            onSuccess: () => toast.success(`${comp.componentId} load → ${value}`),
                            onError: (err) => toast.error(formatTwinError(err)),
                          },
                        )
                      }
                    >
                      <SelectTrigger
                        aria-label={`Load profile for ${comp.componentId}`}
                        className="h-8 w-32 text-xs"
                      >
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        {LOAD_PROFILES.map((p) => (
                          <SelectItem key={p} value={p}>
                            {p}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  </TableCell>
                  <TableCell>
                    <div className="flex items-center gap-2">
                      <Badge variant={healthBadgeVariant(comp.healthProfile)}>
                        {comp.healthProfile}
                      </Badge>
                      <Select
                        value={comp.healthProfile}
                        onValueChange={(value) =>
                          configureComponent.mutate(
                            {
                              componentId: comp.componentId,
                              healthProfile: value as HealthProfile,
                            },
                            {
                              onSuccess: () =>
                                toast.success(`${comp.componentId} health → ${value}`),
                              onError: (err) => toast.error(formatTwinError(err)),
                            },
                          )
                        }
                      >
                        <SelectTrigger
                          aria-label={`Health profile for ${comp.componentId}`}
                          className="h-8 w-32 text-xs"
                        >
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          {HEALTH_PROFILES.map((h) => (
                            <SelectItem key={h} value={h}>
                              {h}
                            </SelectItem>
                          ))}
                        </SelectContent>
                      </Select>
                    </div>
                  </TableCell>
                  <TableCell className="font-mono text-xs tabular-nums">
                    {comp.emittedTotal} / {comp.receivedTotal}
                  </TableCell>
                  <TableCell className="tabular-nums">
                    <Badge variant={comp.emitErrors > 0 ? 'destructive' : 'secondary'}>
                      {comp.emitErrors}
                    </Badge>
                  </TableCell>
                  <TableCell className="text-right">
                    <Button
                      type="button"
                      size="sm"
                      variant="outline"
                      disabled={tickComponent.isPending}
                      onClick={() =>
                        tickComponent.mutate(comp.componentId, {
                          onSuccess: () => toast.info(`Ticked ${comp.componentId}`),
                          onError: (err) => toast.error(formatTwinError(err)),
                        })
                      }
                    >
                      <Play aria-hidden="true" className="mr-1 h-3 w-3" />
                      Tick
                    </Button>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </CardContent>
      </Card>
    </div>
  );
}

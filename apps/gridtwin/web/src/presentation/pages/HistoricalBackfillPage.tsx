/** Page 4: Deterministic SimulationClock controls + Fast-Forward Historical Backfill Studio. */

import { Database } from 'lucide-react';
import * as React from 'react';
import { toast } from 'sonner';
import {
  Badge,
  Button,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  Input,
  Label,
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
import {
  useTwinBackfillJobs,
  useTwinClock,
  useTwinMutations,
} from '@/application/use-twin-queries';
import type { BackfillMode } from '@/domain/twin-models';
import { formatTwinError } from '@/ports/twin-client';
import { SimulationClockCard } from '@/presentation/components/SimulationClockCard';
import {
  EmptyState,
  ErrorBanner,
  LoadingView,
} from '@/presentation/components/StateViews';

export function HistoricalBackfillPage() {
  const clockQuery = useTwinClock();
  const jobsQuery = useTwinBackfillJobs();
  const { runBackfill } = useTwinMutations();

  const [mode, setMode] = React.useState<BackfillMode>('BRONZE_DROP');
  const [days, setDays] = React.useState('7');
  const [maxMeters, setMaxMeters] = React.useState('10');
  const [poisonRows, setPoisonRows] = React.useState('0');

  if (clockQuery.isLoading || jobsQuery.isLoading) {
    return <LoadingView label="Loading clock and backfill studio" />;
  }
  if (clockQuery.isError) {
    return (
      <ErrorBanner
        error={clockQuery.error}
        onRetry={() => {
          void clockQuery.refetch();
        }}
      />
    );
  }
  if (jobsQuery.isError) {
    return (
      <ErrorBanner
        error={jobsQuery.error}
        onRetry={() => {
          void jobsQuery.refetch();
        }}
      />
    );
  }

  const jobs = jobsQuery.data ?? [];

  const handleRunBackfill = (e: React.FormEvent) => {
    e.preventDefault();
    const parsedDays = Number.parseInt(days, 10);
    const parsedMeters = maxMeters.trim() ? Number.parseInt(maxMeters, 10) : undefined;
    const parsedPoison = Number.parseInt(poisonRows, 10);
    runBackfill.mutate(
      {
        mode,
        days: Number.isFinite(parsedDays) ? parsedDays : 7,
        intervalMinutes: 15,
        chunkRows: 50_000,
        maxMeters: parsedMeters && Number.isFinite(parsedMeters) ? parsedMeters : undefined,
        injectPoisonRows: Number.isFinite(parsedPoison) ? parsedPoison : 0,
      },
      {
        onSuccess: (result) =>
          toast.success(
            `Backfill ${result.jobId} completed: ${result.intervalsGenerated.toLocaleString()} intervals`,
          ),
        onError: (err) => toast.error(formatTwinError(err)),
      },
    );
  };

  return (
    <div className="space-y-6">
      <PageHeader
        title="Historical Backfill"
        description="Control GridTwin's deterministic SimulationClock and run Zero-Dual-Schema historical AMI backfills."
      />

      {runBackfill.isError ? (
        <ErrorBanner title="Backfill Job Failed" error={runBackfill.error} />
      ) : null}

      <SimulationClockCard clock={clockQuery.data} />

      <Card>
        <CardHeader>
          <CardTitle>Fast-Forward Historical Backfill</CardTitle>
          <CardDescription>
            Emits authentic Landis+Gyr CMEP CSV Bronze batches or passes chunks directly through
            Integrena&apos;s real Pre-VEE engine (zero dual Silver schema).
          </CardDescription>
        </CardHeader>
        <CardContent>
          <form onSubmit={handleRunBackfill} className="grid grid-cols-1 gap-4 sm:grid-cols-5">
            <div className="space-y-1.5 sm:col-span-2">
              <Label htmlFor="backfill-mode-select">Output Mode</Label>
              <Select value={mode} onValueChange={(v) => setMode(v as BackfillMode)}>
                <SelectTrigger id="backfill-mode-select">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="BRONZE_DROP">Authentic Bronze Drop</SelectItem>
                  <SelectItem value="IN_PROCESS_NORMALIZER">In-Process Pre-VEE Normalizer</SelectItem>
                </SelectContent>
              </Select>
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="backfill-days-input">Days (1-365)</Label>
              <Input
                id="backfill-days-input"
                type="number"
                min={1}
                max={365}
                value={days}
                onChange={(e) => setDays(e.target.value)}
              />
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="backfill-meters-input">Max Meters</Label>
              <Input
                id="backfill-meters-input"
                type="number"
                min={1}
                value={maxMeters}
                onChange={(e) => setMaxMeters(e.target.value)}
              />
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="backfill-poison-input">Poison Rows</Label>
              <Input
                id="backfill-poison-input"
                type="number"
                min={0}
                value={poisonRows}
                onChange={(e) => setPoisonRows(e.target.value)}
              />
            </div>

            <div className="flex items-end sm:col-span-5">
              <Button type="submit" disabled={runBackfill.isPending}>
                <Database aria-hidden="true" className="mr-1.5 h-4 w-4" />
                {runBackfill.isPending ? 'Generating Backfill...' : 'Run Backfill'}
              </Button>
            </div>
          </form>
        </CardContent>
      </Card>

      {jobs.length === 0 ? (
        <EmptyState
          title="No backfill jobs recorded yet"
          description="Submit a Fast-Forward Historical Backfill above to generate physics-consistent AMI datasets."
        />
      ) : (
        <Card>
          <CardHeader>
            <CardTitle>Recent Backfill Jobs ({jobs.length})</CardTitle>
          </CardHeader>
          <CardContent>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Job ID</TableHead>
                  <TableHead>Mode</TableHead>
                  <TableHead>Status</TableHead>
                  <TableHead>Intervals / Chunks</TableHead>
                  <TableHead>Valid / Quarantined</TableHead>
                  <TableHead>True / Theft kWh</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {jobs.map((job) => (
                  <TableRow key={job.jobId}>
                    <TableCell className="font-mono text-xs">{job.jobId}</TableCell>
                    <TableCell className="text-xs">{job.mode}</TableCell>
                    <TableCell>
                      <Badge variant={job.status === 'COMPLETED' ? 'success' : 'destructive'}>
                        {job.status}
                      </Badge>
                    </TableCell>
                    <TableCell className="font-mono text-xs tabular-nums">
                      {job.intervalsGenerated.toLocaleString()} ({job.chunksEmitted})
                    </TableCell>
                    <TableCell className="font-mono text-xs tabular-nums">
                      {job.normalizerValidRows} / {job.normalizerQuarantinedRows}
                    </TableCell>
                    <TableCell className="font-mono text-xs tabular-nums">
                      {job.totalTrueKwh.toFixed(1)} / {job.totalPlantedTheftKwh.toFixed(1)}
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

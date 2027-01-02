/** Historical Backfill page: SimulationClock controls + backfill launcher + DataTable job ledger. */

import { Database } from 'lucide-react';
import * as React from 'react';
import { toast } from 'sonner';
import {
  Button,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  DataTable,
  FormSection,
  Input,
  Label,
  PageErrorBanner,
  PageHeader,
  PageLoadingSkeleton,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import {
  useTwinBackfillJobs,
  useTwinClock,
  useTwinMutations,
} from '@/application/use-twin-queries';
import type { BackfillMode } from '@/domain/twin-models';
import { describeTwinError, formatTwinError } from '@/ports/twin-client';
import { BACKFILL_JOB_COLUMNS } from '@/presentation/components/backfill-columns';
import { SimulationClockCard } from '@/presentation/components/SimulationClockCard';

export function HistoricalBackfillPage() {
  const clockQuery = useTwinClock();
  const jobsQuery = useTwinBackfillJobs();
  const { runBackfill } = useTwinMutations();

  const [mode, setMode] = React.useState<BackfillMode>('BRONZE_DROP');
  const [days, setDays] = React.useState('7');
  const [maxMeters, setMaxMeters] = React.useState('10');
  const [poisonRows, setPoisonRows] = React.useState('0');

  if (clockQuery.isLoading || jobsQuery.isLoading) {
    return <PageLoadingSkeleton label="Loading clock and backfill studio" />;
  }
  if (clockQuery.isError) {
    const err = describeTwinError(clockQuery.error);
    return (
      <PageErrorBanner
        title="GridTwin Control Plane Error"
        message={err.message}
        remediationHint={err.remediationHint}
        onRetry={() => {
          void clockQuery.refetch();
        }}
      />
    );
  }
  if (jobsQuery.isError) {
    const err = describeTwinError(jobsQuery.error);
    return (
      <PageErrorBanner
        title="GridTwin Control Plane Error"
        message={err.message}
        remediationHint={err.remediationHint}
        onRetry={() => {
          void jobsQuery.refetch();
        }}
      />
    );
  }

  const clock = clockQuery.data;
  const jobs = jobsQuery.data ?? [];

  const handleBackfillSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    const parsedDays = Math.max(1, Number.parseInt(days, 10) || 1);
    const parsedMeters = Math.max(1, Number.parseInt(maxMeters, 10) || 10);
    const parsedPoison = Math.max(0, Number.parseInt(poisonRows, 10) || 0);
    runBackfill.mutate(
      {
        mode,
        days: parsedDays,
        intervalMinutes: 15,
        chunkRows: 10000,
        maxMeters: parsedMeters,
        includeLateArrivals: false,
        injectPoisonRows: parsedPoison,
      },
      {
        onSuccess: (res) => {
          toast.success(
            `Backfill ${res.jobId} completed: ${res.intervalsGenerated.toLocaleString()} intervals.`,
          );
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
        title="Historical Backfill"
        description="Control deterministic SimulationClock time progression and generate physics-consistent multi-day AMI datasets."
      />

      {clock ? <SimulationClockCard clock={clock} /> : null}

      {runBackfill.isError ? (
        <PageErrorBanner title="Backfill Job Failed" {...describeTwinError(runBackfill.error)} />
      ) : null}

      <Card>
        <CardHeader>
          <CardTitle>Fast-Forward Historical AMI Backfill</CardTitle>
          <CardDescription>
            Streams bounded-memory CMEP chunks through Bronze file drops or direct solutions/energy
            Pre-VEE normalization (zero dual Silver schema).
          </CardDescription>
        </CardHeader>
        <CardContent>
          <form onSubmit={handleBackfillSubmit} className="grid grid-cols-1 gap-4 sm:grid-cols-5">
            <div className="space-y-1.5 sm:col-span-2">
              <Label htmlFor="backfill-mode-select">Backfill Mode</Label>
              <Select value={mode} onValueChange={(v) => setMode(v as BackfillMode)}>
                <SelectTrigger id="backfill-mode-select">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="BRONZE_DROP">BRONZE_DROP (Authentic Ingestion)</SelectItem>
                  <SelectItem value="IN_PROCESS_NORMALIZER">
                    IN_PROCESS_NORMALIZER (Pre-VEE)
                  </SelectItem>
                </SelectContent>
              </Select>
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="backfill-days-input">Days</Label>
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

      <FormSection title={`Recent Backfill Jobs (${jobs.length})`}>
        <DataTable
          variant="grid"
          maxHeight="none"
          data={jobs}
          columns={BACKFILL_JOB_COLUMNS}
          getRowId={(job) => job.jobId}
          ariaLabel="Recent backfill jobs"
          emptyTitle="No backfill jobs recorded yet"
          emptyDescription="Submit a Fast-Forward Historical Backfill above to generate physics-consistent AMI datasets."
        />
      </FormSection>
    </div>
  );
}

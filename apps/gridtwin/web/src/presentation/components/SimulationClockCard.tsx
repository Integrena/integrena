/** Deterministic SimulationClock controls card (Live 1x/15x/60x, Freeze, +15m Step). */

import { FastForward, Pause, Play, StepForward } from 'lucide-react';
import { toast } from 'sonner';
import { Button, Card, CardContent, CardDescription, CardHeader, CardTitle } from '@integrena/ui';
import { useTwinMutations } from '@/application/use-twin-queries';
import type { ClockSnapshot } from '@/domain/twin-models';
import { formatTwinError } from '@/ports/twin-client';

export function SimulationClockCard({ clock }: { readonly clock: ClockSnapshot | undefined }) {
  const { configureClock, stepClock } = useTwinMutations();

  return (
    <Card>
      <CardHeader>
        <CardTitle>Simulation Clock</CardTitle>
        <CardDescription>
          {clock
            ? `Current UTC: ${clock.currentUtc} · Mode: ${clock.mode} (${clock.speedMultiplier}x)`
            : 'Clock snapshot unavailable'}
        </CardDescription>
      </CardHeader>
      <CardContent className="flex flex-wrap items-center gap-2">
        <Button
          type="button"
          size="sm"
          variant={clock?.mode === 'LIVE_REALTIME' ? 'default' : 'outline'}
          disabled={configureClock.isPending}
          onClick={() =>
            configureClock.mutate(
              { mode: 'LIVE_REALTIME', speedMultiplier: 1 },
              {
                onSuccess: () => toast.info('Clock set to Live 1x'),
                onError: (err) => toast.error(formatTwinError(err)),
              },
            )
          }
        >
          <Play aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
          Live 1x
        </Button>
        <Button
          type="button"
          size="sm"
          variant={
            clock?.mode === 'LIVE_ACCELERATED' && clock.speedMultiplier === 15
              ? 'default'
              : 'outline'
          }
          disabled={configureClock.isPending}
          onClick={() =>
            configureClock.mutate(
              { mode: 'LIVE_ACCELERATED', speedMultiplier: 15 },
              {
                onSuccess: () => toast.info('Clock accelerated to 15x'),
                onError: (err) => toast.error(formatTwinError(err)),
              },
            )
          }
        >
          <FastForward aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
          15x
        </Button>
        <Button
          type="button"
          size="sm"
          variant={
            clock?.mode === 'LIVE_ACCELERATED' && clock.speedMultiplier === 60
              ? 'default'
              : 'outline'
          }
          disabled={configureClock.isPending}
          onClick={() =>
            configureClock.mutate(
              { mode: 'LIVE_ACCELERATED', speedMultiplier: 60 },
              {
                onSuccess: () => toast.info('Clock accelerated to 60x'),
                onError: (err) => toast.error(formatTwinError(err)),
              },
            )
          }
        >
          <FastForward aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
          60x
        </Button>
        <Button
          type="button"
          size="sm"
          variant={clock?.mode === 'FROZEN' ? 'default' : 'outline'}
          disabled={configureClock.isPending}
          onClick={() =>
            configureClock.mutate(
              { mode: 'FROZEN' },
              {
                onSuccess: () => toast.info('Clock frozen'),
                onError: (err) => toast.error(formatTwinError(err)),
              },
            )
          }
        >
          <Pause aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
          Freeze
        </Button>
        <Button
          type="button"
          size="sm"
          variant="secondary"
          disabled={stepClock.isPending}
          onClick={() =>
            stepClock.mutate(900, {
              onSuccess: () => toast.info('Advanced clock +15m'),
              onError: (err) => toast.error(formatTwinError(err)),
            })
          }
        >
          <StepForward aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
          +15m Step
        </Button>
      </CardContent>
    </Card>
  );
}

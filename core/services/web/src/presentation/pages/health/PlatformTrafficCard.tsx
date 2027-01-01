import { Card, CardContent, CardHeader, CardTitle, StatusBadge, StatusTone } from '@integrena/ui';
import { Activity, AlertTriangle, CheckCircle2 } from 'lucide-react';
import React from 'react';
import type { HealthOverview } from '../../../domain';
import { formatInteger } from '../../shared';

export interface PlatformTrafficCardProps {
  readonly overview: HealthOverview;
}

export function PlatformTrafficCard({ overview }: PlatformTrafficCardProps): React.JSX.Element {
  const hasFailures = overview.quarantinedEvents24h > 0 || overview.deliveriesFailed24h > 0;
  const totalVolume = Math.max(
    overview.inboundEvents24h,
    overview.deliveriesSucceeded24h + overview.deliveriesFailed24h + overview.quarantinedEvents24h,
    1,
  );
  const deliveredPct = Math.min(100, (overview.deliveriesSucceeded24h / totalVolume) * 100);
  const quarantinedPct = Math.min(
    100 - deliveredPct,
    (overview.quarantinedEvents24h / totalVolume) * 100,
  );
  const failedPct = Math.min(
    100 - deliveredPct - quarantinedPct,
    (overview.deliveriesFailed24h / totalVolume) * 100,
  );

  return (
    <Card>
      <CardHeader className="flex flex-row flex-wrap items-center justify-between gap-2 pb-3">
        <CardTitle className="flex items-center gap-2 text-sm font-semibold">
          {hasFailures ? (
            <AlertTriangle aria-hidden="true" className="h-4 w-4 text-status-warning-fg" />
          ) : (
            <CheckCircle2 aria-hidden="true" className="h-4 w-4 text-status-healthy-fg" />
          )}
          <span>24-Hour Platform Flow &amp; Correlation Health</span>
        </CardTitle>
        <StatusBadge
          label={hasFailures ? 'ATTENTION REQUIRED' : 'HEALTHY'}
          tone={hasFailures ? StatusTone.WARNING : StatusTone.HEALTHY}
        />
      </CardHeader>
      <CardContent className="space-y-4">
        <div
          role="img"
          aria-label="24-hour platform event flow distribution bar"
          className="flex h-2.5 w-full overflow-hidden rounded-full bg-muted"
        >
          {deliveredPct > 0 ? (
            <div
              style={{ width: `${deliveredPct}%` }}
              className="bg-success transition-all"
              title={`Delivered: ${formatInteger(overview.deliveriesSucceeded24h)}`}
            />
          ) : null}
          {quarantinedPct > 0 ? (
            <div
              style={{ width: `${quarantinedPct}%` }}
              className="bg-warning transition-all"
              title={`Quarantined: ${formatInteger(overview.quarantinedEvents24h)}`}
            />
          ) : null}
          {failedPct > 0 ? (
            <div
              style={{ width: `${failedPct}%` }}
              className="bg-destructive transition-all"
              title={`Failed Deliveries: ${formatInteger(overview.deliveriesFailed24h)}`}
            />
          ) : null}
        </div>

        <div className="grid grid-cols-2 gap-3 text-xs sm:grid-cols-5">
          <div className="space-y-0.5">
            <div className="flex items-center gap-1.5 text-muted-foreground">
              <Activity aria-hidden="true" className="h-3 w-3" />
              <span>Inbound Events</span>
            </div>
            <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
              {formatInteger(overview.inboundEvents24h)}
            </div>
          </div>
          <div className="space-y-0.5">
            <div className="flex items-center gap-1.5 text-muted-foreground">
              <span aria-hidden="true" className="h-2 w-2 rounded-full bg-success" />
              <span>Delivered</span>
            </div>
            <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
              {formatInteger(overview.deliveriesSucceeded24h)}
            </div>
          </div>
          <div className="space-y-0.5">
            <div className="flex items-center gap-1.5 text-muted-foreground">
              <span aria-hidden="true" className="h-2 w-2 rounded-full bg-warning" />
              <span>Quarantined</span>
            </div>
            <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
              {formatInteger(overview.quarantinedEvents24h)}
            </div>
          </div>
          <div className="space-y-0.5">
            <div className="flex items-center gap-1.5 text-muted-foreground">
              <span aria-hidden="true" className="h-2 w-2 rounded-full bg-destructive" />
              <span>Failed Deliveries</span>
            </div>
            <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
              {formatInteger(overview.deliveriesFailed24h)}
            </div>
          </div>
          <div className="space-y-0.5">
            <div className="text-muted-foreground">Waiting / Expired Correlations</div>
            <div className="font-mono text-sm font-semibold tabular-nums text-foreground">
              {formatInteger(overview.waitingCorrelations)} /{' '}
              {formatInteger(overview.expiredCorrelations24h)}
            </div>
          </div>
        </div>
      </CardContent>
    </Card>
  );
}

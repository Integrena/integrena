import { Alert, AlertDescription, AlertTitle, Badge, Button } from '@integrena/ui';
import { AlertTriangle, ChevronDown, ChevronUp } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import type { OrphanQualityReport } from '../../../domain';
import { formatInteger } from '../../shared';

export interface OrphanQualityAlertProps {
  readonly report: OrphanQualityReport | undefined;
  readonly onSelectEntity: (entityKey: string) => void;
}

export function OrphanQualityAlert({
  report,
  onSelectEntity,
}: OrphanQualityAlertProps): React.JSX.Element | null {
  const [expanded, setExpanded] = useState(false);

  const nonZeroOrphans = useMemo(
    () => (report?.checks ?? []).filter((c) => c.orphanCount > 0),
    [report?.checks],
  );

  if (!report || report.totalOrphanCount <= 0) {
    return null;
  }

  return (
    <Alert className="border-status-warning-border bg-status-warning-bg/40">
      <AlertTriangle aria-hidden="true" className="h-4 w-4 text-status-warning-fg" />
      <div className="flex w-full flex-col gap-2">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <AlertTitle className="text-sm font-medium text-foreground">
            {formatInteger(report.totalOrphanCount)} cross-entity business-key references pending
            upstream sync
          </AlertTitle>
          <Button
            type="button"
            variant="ghost"
            size="xs"
            aria-expanded={expanded}
            onClick={() => setExpanded((prev) => !prev)}
            className="gap-1 text-xs"
          >
            <span>{expanded ? 'Hide checks' : 'View checks'}</span>
            {expanded ? (
              <ChevronUp aria-hidden="true" className="h-3.5 w-3.5" />
            ) : (
              <ChevronDown aria-hidden="true" className="h-3.5 w-3.5" />
            )}
          </Button>
        </div>
        {expanded ? (
          <AlertDescription className="grid grid-cols-1 gap-2 pt-1 sm:grid-cols-2 lg:grid-cols-3">
            {nonZeroOrphans.map((check) => (
              <button
                key={check.checkKey}
                type="button"
                onClick={() => onSelectEntity(check.sourceEntityKey)}
                className="flex cursor-pointer items-center justify-between gap-2 rounded-md border border-border bg-card px-3 py-2 text-left text-xs transition-colors hover:border-primary/40 hover:bg-muted/40"
              >
                <span className="min-w-0 truncate text-foreground">{check.label}</span>
                <Badge variant="outline" className="shrink-0 font-mono tabular-nums">
                  {formatInteger(check.orphanCount)}
                </Badge>
              </button>
            ))}
          </AlertDescription>
        ) : null}
      </div>
    </Alert>
  );
}

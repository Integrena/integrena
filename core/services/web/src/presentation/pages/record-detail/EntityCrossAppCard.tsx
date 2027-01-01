import { Badge, Button, CopyableIdPill, FormSection, StatusBadge } from '@integrena/ui';
import { ArrowUpRight, RotateCcw } from 'lucide-react';
import React from 'react';
import { type EntityGroupDetail, type GemCrosswalkEntry, GemSyncStatus } from '../../../domain';
import { type CockpitNavigateFn, formatSupportFailure, mapOpsStatusTone } from '../../shared';

export interface EntityCrossAppCardProps {
  readonly group: EntityGroupDetail;
  readonly canReplay?: boolean;
  readonly onReplayEntry?: (entry: GemCrosswalkEntry) => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function EntityCrossAppCard({
  group,
  canReplay = false,
  onReplayEntry,
  onNavigate,
}: EntityCrossAppCardProps): React.JSX.Element {
  const syncedCount = group.gemEntries.filter(
    (e) => e.syncStatus === GemSyncStatus.SYNCED,
  ).length;
  const failedCount = group.gemEntries.filter(
    (e) => e.syncStatus === GemSyncStatus.FAILED,
  ).length;

  return (
    <FormSection
      title={`Cross-App Identity Map (${group.gemEntries.length} apps)`}
      description={`Group ${group.groupId}${group.naturalKey ? ` · Key ${group.naturalKey}` : ''} · ${syncedCount} synced${failedCount > 0 ? `, ${failedCount} failed` : ''}`}
    >
      <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
        {group.gemEntries.map((entry) => {
          const isFailed =
            entry.syncStatus === GemSyncStatus.FAILED ||
            entry.syncStatus === GemSyncStatus.CONFLICT;
          const failureInfo =
            entry.lastErrorCode || entry.lastErrorSummary
              ? formatSupportFailure({
                  code: entry.lastErrorCode,
                  detail: entry.lastErrorSummary,
                  targetSystem: entry.externalSystem,
                })
              : null;
          return (
            <div
              key={entry.id}
              className={`rounded-lg border p-3.5 transition-colors ${
                isFailed
                  ? 'border-status-danger-border bg-status-danger-bg/30'
                  : 'border-border bg-card'
              }`}
            >
              <div className="flex items-start justify-between gap-2">
                <div className="min-w-0 space-y-1">
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className="text-sm font-semibold text-foreground">
                      {entry.externalSystem}
                    </span>
                    <Badge variant="outline" className="font-mono text-[0.6875rem]">
                      {entry.externalEntity}
                    </Badge>
                    {entry.isOrigin ? (
                      <Badge variant="secondary" className="text-[0.6875rem]">
                        Primary
                      </Badge>
                    ) : null}
                  </div>
                  <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
                    <span>External ID:</span>
                    <CopyableIdPill value={entry.externalId} />
                  </div>
                </div>
                <StatusBadge label={entry.syncStatus} tone={mapOpsStatusTone(entry.syncStatus)} />
              </div>

              {failureInfo ? (
                <div className="mt-2 rounded bg-status-danger-bg/60 px-2.5 py-1.5 text-xs text-status-danger-fg">
                  <p className="font-semibold">{failureInfo.headline}</p>
                  <p className="mt-0.5">{failureInfo.reason}</p>
                </div>
              ) : null}

              <div className="mt-3 flex flex-wrap items-center justify-between gap-2 border-t border-border/60 pt-2 text-xs text-muted-foreground">
                <span className="font-mono">
                  {entry.lastOperation} · {entry.lifecycleState}
                </span>
                <div className="flex items-center gap-1.5">
                  {entry.lastTraceId ? (
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      className="h-7 gap-1 px-2 text-xs"
                      onClick={() =>
                        onNavigate({ to: '/lineage', q: entry.lastTraceId ?? undefined })
                      }
                    >
                      <span>Trace</span>
                      <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
                    </Button>
                  ) : null}
                  {isFailed && canReplay && onReplayEntry ? (
                    <Button
                      type="button"
                      variant="outline"
                      size="sm"
                      className="h-7 gap-1 px-2 text-xs"
                      onClick={() => onReplayEntry(entry)}
                    >
                      <RotateCcw aria-hidden="true" className="h-3 w-3" />
                      <span>Replay App</span>
                    </Button>
                  ) : null}
                </div>
              </div>
            </div>
          );
        })}
      </div>
    </FormSection>
  );
}

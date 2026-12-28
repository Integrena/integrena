import {
  Badge,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  CopyableIdPill,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import { AlertTriangle, ChevronDown, ChevronRight } from 'lucide-react';
import React, { useState } from 'react';
import type { DataRecordRawEventLineage } from '../../../domain';
import { PayloadBodyBlock } from '../../shared/pipeline/PipelineSharedBlocks';
import { formatBytesCompact, mapOpsStatusTone } from '../../shared/status-mapping';

export interface QuarantinedInboundEventsCardProps {
  readonly events: readonly DataRecordRawEventLineage[];
}

function readStringField(
  obj: Readonly<Record<string, unknown>> | null | undefined,
  key: string,
): string | null {
  if (!obj) return null;
  const val = obj[key];
  return typeof val === 'string' && val.trim().length > 0 ? val.trim() : null;
}

export function QuarantinedInboundEventsCard({
  events,
}: QuarantinedInboundEventsCardProps): React.JSX.Element {
  const [expandedIds, setExpandedIds] = useState<Readonly<Record<string, boolean>>>(() =>
    events.length === 1 && events[0] ? { [events[0].id]: true } : {},
  );

  const toggleExpanded = (id: string): void => {
    setExpandedIds((prev) => ({ ...prev, [id]: !prev[id] }));
  };

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="flex items-center gap-2 text-base">
          <AlertTriangle aria-hidden="true" className="h-4 w-4 text-status-warning-fg" />
          <span>Quarantined Inbound Events ({events.length})</span>
        </CardTitle>
        <CardDescription>
          Inbound webhook payloads isolated during validation so valid records in the same
          micro-batch could still sync cleanly.
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-3">
        {events.map((ev) => {
          const isOpen = Boolean(expandedIds[ev.id]);
          const reasonCode =
            ev.quarantineReasonCode ??
            readStringField(ev.responsePayloadJson, 'error_code') ??
            'VALIDATION_ERROR';
          const errorMessage = readStringField(ev.responsePayloadJson, 'error');
          const remediationHint = readStringField(ev.responsePayloadJson, 'remediation_hint');
          const recordKey = readStringField(ev.responsePayloadJson, 'record_key');

          return (
            <div
              key={ev.id}
              className="rounded-lg border border-border/80 bg-card/60 transition-colors"
            >
              <button
                type="button"
                onClick={() => toggleExpanded(ev.id)}
                className="flex w-full flex-wrap items-center justify-between gap-3 px-4 py-3 text-left hover:bg-muted/40"
                aria-expanded={isOpen}
              >
                <div className="flex min-w-0 items-center gap-2.5">
                  {isOpen ? (
                    <ChevronDown aria-hidden="true" className="h-4 w-4 shrink-0 text-muted-foreground" />
                  ) : (
                    <ChevronRight aria-hidden="true" className="h-4 w-4 shrink-0 text-muted-foreground" />
                  )}
                  <StatusBadge label={ev.status} tone={mapOpsStatusTone(ev.status)} />
                  <Badge variant="outline" className="font-mono text-xs">
                    {reasonCode}
                  </Badge>
                  {recordKey ? (
                    <span className="truncate font-mono text-xs font-medium text-foreground">
                      {recordKey}
                    </span>
                  ) : null}
                </div>
                <div className="flex items-center gap-3 text-xs text-muted-foreground">
                  <span className="font-mono">{ev.sourceSystem}</span>
                  <span>{formatBytesCompact(ev.payloadBytes)}</span>
                  <span title={formatUtcTimestamp(ev.receivedAtUtc)} className="font-mono tabular-nums">
                    {formatLocalTimestamp(ev.receivedAtUtc)}
                  </span>
                </div>
              </button>

              {isOpen ? (
                <div className="space-y-4 border-t border-border/70 px-4 py-4">
                  <div className="flex flex-wrap items-center gap-4 text-xs">
                    <span className="text-muted-foreground">
                      Audit ID: <CopyableIdPill value={ev.id} truncateLength={26} />
                    </span>
                    {ev.traceId ? (
                      <span className="text-muted-foreground">
                        Webhook Trace ID: <CopyableIdPill value={ev.traceId} truncateLength={26} />
                      </span>
                    ) : null}
                  </div>

                  {errorMessage || remediationHint ? (
                    <div className="rounded-md border border-status-critical-border bg-status-critical-bg/50 px-3.5 py-2.5 text-xs">
                      {errorMessage ? (
                        <p className="font-medium text-foreground">{errorMessage}</p>
                      ) : null}
                      {remediationHint ? (
                        <p className="mt-1 text-muted-foreground">
                          Remediation: {remediationHint}
                        </p>
                      ) : null}
                    </div>
                  ) : null}

                  <PayloadBodyBlock
                    title="Untouched Inbound Payload"
                    payload={ev.requestPayloadJson}
                    emptyText={
                      ev.bronzeUri
                        ? `Payload archived in Bronze storage: ${ev.bronzeUri}`
                        : 'Payload redacted or unavailable (requires PII_VIEWER).'
                    }
                  />
                </div>
              ) : null}
            </div>
          );
        })}
      </CardContent>
    </Card>
  );
}

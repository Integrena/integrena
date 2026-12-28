import {
  Badge,
  Button,
  CopyableIdPill,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import { ChevronDown, ChevronRight, GitBranch } from 'lucide-react';
import React from 'react';
import type { DataRecordRawEventLineage } from '../../domain';
import { PayloadBodyBlock } from './pipeline/PipelineSharedBlocks';
import { formatBytesCompact, mapOpsStatusTone } from './status-mapping';

export function readPayloadStringField(
  obj: Readonly<Record<string, unknown>> | null | undefined,
  key: string,
): string | null {
  if (!obj) return null;
  const val = obj[key];
  return typeof val === 'string' && val.trim().length > 0 ? val.trim() : null;
}

export interface InboundEventAuditRowProps {
  readonly event: DataRecordRawEventLineage;
  readonly isOpen: boolean;
  readonly variant: 'stream' | 'quarantine';
  readonly onToggle: () => void;
  readonly onOpenPipeline?: (traceId: string) => void;
}

export function InboundEventAuditRow({
  event: ev,
  isOpen,
  variant,
  onToggle,
  onOpenPipeline,
}: InboundEventAuditRowProps): React.JSX.Element {
  const reasonCode =
    ev.quarantineReasonCode ??
    readPayloadStringField(ev.responsePayloadJson, 'error_code') ??
    (variant === 'quarantine' ? 'VALIDATION_ERROR' : null);
  const errorMessage = readPayloadStringField(ev.responsePayloadJson, 'error');
  const remediationHint = readPayloadStringField(ev.responsePayloadJson, 'remediation_hint');
  const recordKey = readPayloadStringField(ev.responsePayloadJson, 'record_key');

  return (
    <div className="rounded-lg border border-border/80 bg-card/60 transition-colors">
      <button
        type="button"
        onClick={onToggle}
        aria-expanded={isOpen}
        className="flex w-full flex-wrap items-center justify-between gap-3 px-4 py-3 text-left hover:bg-muted/40"
      >
        <div className="flex min-w-0 items-center gap-2.5">
          {isOpen ? (
            <ChevronDown aria-hidden="true" className="h-4 w-4 shrink-0 text-muted-foreground" />
          ) : (
            <ChevronRight aria-hidden="true" className="h-4 w-4 shrink-0 text-muted-foreground" />
          )}
          <StatusBadge label={ev.status} tone={mapOpsStatusTone(ev.status)} />
          {variant === 'stream' ? (
            <Badge variant="outline" className="font-mono text-xs">
              {ev.eventType}
            </Badge>
          ) : null}
          {reasonCode ? (
            <Badge
              variant={variant === 'quarantine' ? 'outline' : 'secondary'}
              className="font-mono text-xs"
            >
              {reasonCode}
            </Badge>
          ) : null}
          {recordKey ? (
            <span className="truncate font-mono text-xs font-medium text-foreground">
              {recordKey}
            </span>
          ) : null}
        </div>

        <div className="flex items-center gap-3 text-xs text-muted-foreground">
          {variant === 'stream' && ev.traceId ? (
            <span className="hidden font-mono sm:inline">{ev.traceId}</span>
          ) : (
            <span className="font-mono">{ev.sourceSystem}</span>
          )}
          <span>{formatBytesCompact(ev.payloadBytes)}</span>
          <span title={formatUtcTimestamp(ev.receivedAtUtc)} className="font-mono tabular-nums">
            {formatLocalTimestamp(ev.receivedAtUtc)}
          </span>
        </div>
      </button>

      {isOpen ? (
        <div className="space-y-4 border-t border-border/70 px-4 py-4">
          <div className="flex flex-wrap items-center justify-between gap-3 text-xs">
            <div className="flex flex-wrap items-center gap-4">
              <span className="text-muted-foreground">
                Audit ID: <CopyableIdPill value={ev.id} truncateLength={26} />
              </span>
              {ev.traceId ? (
                <span className="text-muted-foreground">
                  {variant === 'quarantine' ? 'Webhook Trace ID:' : 'Trace ID:'}{' '}
                  <CopyableIdPill value={ev.traceId} truncateLength={26} />
                </span>
              ) : null}
              {variant === 'stream' ? (
                <span className="text-muted-foreground">
                  Endpoint: <span className="font-mono text-foreground">{ev.sourceSystem}</span>
                </span>
              ) : null}
            </div>
            {onOpenPipeline && ev.traceId ? (
              <Button
                type="button"
                variant="outline"
                size="sm"
                className="h-7 gap-1.5 text-xs"
                onClick={() => onOpenPipeline(ev.traceId ?? '')}
              >
                <GitBranch aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Open Pipeline</span>
              </Button>
            ) : null}
          </div>

          {errorMessage || remediationHint ? (
            <div className="rounded-md border border-status-critical-border bg-status-critical-bg/50 px-3.5 py-2.5 text-xs">
              {errorMessage ? <p className="font-medium text-foreground">{errorMessage}</p> : null}
              {remediationHint ? (
                <p className="mt-1 text-muted-foreground">Remediation: {remediationHint}</p>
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
}

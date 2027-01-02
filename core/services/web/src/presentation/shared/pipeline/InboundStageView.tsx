import {
  Alert,
  AlertDescription,
  AlertTitle,
  Badge,
  Button,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import { AlertTriangle, ArrowDownLeft, CheckCircle2 } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  type DataRecordRawEventLineage,
  PipelineStageOutcomeKind,
  WorkflowExecutionStatus,
  type WorkflowStageSummary,
} from '../../../domain';
import { formatSupportFailure } from '../error-presentation';
import { ReadOnlyFieldGrid } from '../ReadOnlyFieldGrid';
import { formatBytesCompact, mapOpsStatusTone } from '../status-mapping';
import { isInboundErrorStatus, scopeInboundBatchPayload } from './pipeline-payload-scoping';
import { buildInboundTechnicalFields } from './pipeline-technical-fields';
import { PayloadBodyBlock } from './PipelineSharedBlocks';
import { TechnicalDetailsDisclosure } from './TechnicalDetailsDisclosure';

export interface InboundStageViewProps {
  readonly rawEvent: DataRecordRawEventLineage | null | undefined;
  readonly stageSummary?: WorkflowStageSummary | null;
  readonly recordFocusId?: string | null;
  readonly recordFocusExternalId?: string | null;
  readonly fallbackSourceSystem?: string | null;
  readonly fallbackReceivedAtUtc?: string | null;
}

export function InboundStageView({
  rawEvent,
  stageSummary,
  recordFocusId,
  recordFocusExternalId,
  fallbackSourceSystem,
  fallbackReceivedAtUtc,
}: InboundStageViewProps): React.JSX.Element {
  const [showFullBatch, setShowFullBatch] = useState(false);

  const scopedPayloadInfo = useMemo(
    () => scopeInboundBatchPayload(rawEvent, recordFocusId, recordFocusExternalId, showFullBatch),
    [rawEvent, recordFocusId, recordFocusExternalId, showFullBatch],
  );

  if (!rawEvent) {
    const isHealthyStage =
      stageSummary?.outcome === PipelineStageOutcomeKind.NO_NEW_DATA ||
      stageSummary?.outcome === PipelineStageOutcomeKind.UNCHANGED_SKIPPED ||
      stageSummary?.outcome === PipelineStageOutcomeKind.DATA_PROCESSED;
    return (
      <section
        aria-label="Inbound"
        className="flex items-start gap-3 rounded-lg border border-border/80 bg-muted/20 px-4 py-3"
      >
        {isHealthyStage ? (
          <CheckCircle2
            aria-hidden="true"
            className="mt-0.5 h-4 w-4 shrink-0 text-emerald-700 dark:text-emerald-400"
          />
        ) : (
          <ArrowDownLeft
            aria-hidden="true"
            className="mt-0.5 h-4 w-4 shrink-0 text-muted-foreground"
          />
        )}
        <div className="min-w-0 space-y-0.5 text-xs text-muted-foreground">
          <p className="font-medium text-foreground">
            {stageSummary?.headline ?? 'No inbound request payload recorded for this run.'}
          </p>
          <p>
            {stageSummary?.detail ??
              `${
                fallbackSourceSystem
                  ? `Received from ${fallbackSourceSystem}${
                      fallbackReceivedAtUtc
                        ? ` at ${formatLocalTimestamp(fallbackReceivedAtUtc)}`
                        : ''
                    }. `
                  : ''
              }Inbound request and response payloads are captured automatically on new runs.`}
          </p>
        </div>
      </section>
    );
  }

  const failureInfo =
    rawEvent.remediationHint || rawEvent.quarantineReasonCode
      ? formatSupportFailure({
          code: rawEvent.quarantineReasonCode ?? 'QUARANTINED_EVENT',
          detail: rawEvent.remediationHint,
        })
      : null;

  return (
    <section aria-label="Inbound" className="space-y-3">
      {failureInfo ? (
        <Alert variant="destructive">
          <AlertTriangle aria-hidden="true" className="h-4 w-4" />
          <AlertTitle className="text-xs font-semibold">{failureInfo.headline}</AlertTitle>
          <AlertDescription className="text-xs">
            {failureInfo.reason}
            {failureInfo.action ? ` ${failureInfo.action}` : ''}
          </AlertDescription>
        </Alert>
      ) : null}

      <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border bg-muted/25 px-3.5 py-2 text-xs">
        <div className="flex flex-wrap items-center gap-2">
          <span className="text-muted-foreground">From</span>
          <span className="font-mono font-semibold text-foreground">{rawEvent.sourceSystem}</span>
          {isInboundErrorStatus(rawEvent.status) ? (
            <StatusBadge label={rawEvent.status} tone={mapOpsStatusTone(rawEvent.status)} />
          ) : null}
        </div>
        <span
          title={formatUtcTimestamp(rawEvent.receivedAtUtc)}
          className="font-mono text-xs tabular-nums text-muted-foreground"
        >
          {formatLocalTimestamp(rawEvent.receivedAtUtc)}
        </span>
      </div>

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <PayloadBodyBlock
          title="Request Received"
          payload={scopedPayloadInfo.displayed}
          badge={
            scopedPayloadInfo.hasRecordSlice ? (
              <Badge variant="outline" className="text-xs">
                {showFullBatch
                  ? `Full batch (${scopedPayloadInfo.totalBatchItems} events)`
                  : 'Scoped to this record'}
              </Badge>
            ) : undefined
          }
          headerExtra={
            scopedPayloadInfo.hasRecordSlice ? (
              <Button
                type="button"
                variant="ghost"
                size="xs"
                onClick={() => setShowFullBatch((prev) => !prev)}
              >
                {showFullBatch
                  ? 'Show this record only'
                  : `Show full batch payload (${scopedPayloadInfo.totalBatchItems})`}
              </Button>
            ) : undefined
          }
          emptyText="No inbound request payload was captured for this event."
        />

        <PayloadBodyBlock
          title="Response Returned"
          payload={rawEvent.responsePayloadJson}
          badge={
            rawEvent.httpStatusCode !== null && rawEvent.httpStatusCode !== undefined ? (
              <StatusBadge
                label={`HTTP ${rawEvent.httpStatusCode}`}
                tone={mapOpsStatusTone(
                  rawEvent.httpStatusCode >= 200 && rawEvent.httpStatusCode < 300
                    ? WorkflowExecutionStatus.COMPLETED
                    : WorkflowExecutionStatus.FAILED,
                )}
              />
            ) : undefined
          }
          emptyText="No synchronous response returned (async stream event)."
        />
      </div>

      <TechnicalDetailsDisclosure
        label="Technical Details"
        summary={`${formatBytesCompact(rawEvent.payloadBytes)} · ${rawEvent.eventType}`}
      >
        <ReadOnlyFieldGrid items={buildInboundTechnicalFields(rawEvent)} />
      </TechnicalDetailsDisclosure>
    </section>
  );
}

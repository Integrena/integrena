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
import { AlertTriangle, CheckCircle2, RotateCcw, Send } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  DeliveryStatus,
  type LineageDeliverySummary,
  PipelineStageOutcomeKind,
  PlatformCapability,
  type WorkflowStageSummary,
} from '../../../domain';
import { formatSupportFailure } from '../error-presentation';
import { ReadOnlyFieldGrid } from '../ReadOnlyFieldGrid';
import { mapOpsStatusTone } from '../status-mapping';
import { scopeOutboundBatchRequest } from './pipeline-payload-scoping';
import { buildOutboundTechnicalFields } from './pipeline-technical-fields';
import { PayloadBodyBlock } from './PipelineSharedBlocks';
import { TechnicalDetailsDisclosure } from './TechnicalDetailsDisclosure';

export interface OutboundStageViewProps {
  readonly deliveries: readonly LineageDeliverySummary[];
  readonly stageSummary?: WorkflowStageSummary | null;
  readonly recordFocusId?: string | null;
  readonly recordFocusExternalId?: string | null;
  readonly canReplay?: boolean;
  readonly onReplayDelivery?: (delivery: LineageDeliverySummary) => void;
}

export function OutboundStageView({
  deliveries,
  stageSummary,
  recordFocusId,
  recordFocusExternalId,
  canReplay = false,
  onReplayDelivery,
}: OutboundStageViewProps): React.JSX.Element {
  const defaultIndex = useMemo(() => {
    const failedIdx = deliveries.findIndex((d) => d.status === DeliveryStatus.FAILED);
    return failedIdx >= 0 ? failedIdx : 0;
  }, [deliveries]);
  const [selectedIndex, setSelectedIndex] = useState<number | null>(null);
  const [showFullBatchRequest, setShowFullBatchRequest] = useState(false);

  const safeIndex =
    selectedIndex !== null && selectedIndex < deliveries.length ? selectedIndex : defaultIndex;
  const active = deliveries[safeIndex] ?? null;

  const scopedRequestInfo = useMemo(
    () =>
      scopeOutboundBatchRequest(active, recordFocusId, recordFocusExternalId, showFullBatchRequest),
    [active, recordFocusId, recordFocusExternalId, showFullBatchRequest],
  );

  if (!active) {
    const isHealthyStage =
      stageSummary?.outcome === PipelineStageOutcomeKind.NO_NEW_DATA ||
      stageSummary?.outcome === PipelineStageOutcomeKind.UNCHANGED_SKIPPED ||
      stageSummary?.outcome === PipelineStageOutcomeKind.DELIVERED;
    return (
      <section
        aria-label="Outbound"
        className="flex items-start gap-3 rounded-lg border border-border/80 bg-muted/20 px-4 py-3"
      >
        {isHealthyStage ? (
          <CheckCircle2
            aria-hidden="true"
            className="mt-0.5 h-4 w-4 shrink-0 text-emerald-700 dark:text-emerald-400"
          />
        ) : (
          <Send aria-hidden="true" className="mt-0.5 h-4 w-4 shrink-0 text-muted-foreground" />
        )}
        <div className="min-w-0 space-y-0.5 text-xs text-muted-foreground">
          <p className="font-medium text-foreground">
            {stageSummary?.headline ?? 'No outbound deliveries recorded'}
          </p>
          <p>
            {stageSummary?.detail ??
              'This run has not triggered an outbound request to an external destination system.'}
          </p>
        </div>
      </section>
    );
  }

  const isRetryable =
    active.status === DeliveryStatus.FAILED || active.status === DeliveryStatus.RETRYING;

  const failureInfo =
    active.errorCode || active.errorDetail
      ? formatSupportFailure({
          code: active.errorCode ?? 'DELIVERY_ERROR',
          detail: active.errorDetail,
          httpStatusCode: active.httpStatusCode,
          targetSystem: active.targetSystem,
        })
      : null;

  return (
    <section aria-label="Outbound" className="space-y-3">
      {deliveries.length > 1 ? (
        <div className="flex flex-wrap items-center gap-2">
          {deliveries.map((dlv, idx) => {
            const isSelected = idx === safeIndex;
            return (
              <Button
                key={dlv.id}
                type="button"
                size="xs"
                variant={isSelected ? 'secondary' : 'outline'}
                aria-pressed={isSelected}
                onClick={() => {
                  setSelectedIndex(idx);
                  setShowFullBatchRequest(false);
                }}
                className="h-auto gap-2 py-1"
              >
                <span className="font-mono font-semibold">{dlv.targetSystem}</span>
                <StatusBadge label={dlv.status} tone={mapOpsStatusTone(dlv.status)} />
                {dlv.httpStatusCode !== null ? (
                  <span className="font-mono text-muted-foreground">HTTP {dlv.httpStatusCode}</span>
                ) : null}
              </Button>
            );
          })}
        </div>
      ) : null}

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
          <span className="text-muted-foreground">To</span>
          <span className="font-mono font-semibold text-foreground">{active.targetSystem}</span>
          {active.status !== DeliveryStatus.DELIVERED ? (
            <StatusBadge label={active.status} tone={mapOpsStatusTone(active.status)} />
          ) : null}
        </div>
        <div className="flex items-center gap-2">
          {active.deliveredAtUtc ? (
            <span
              title={formatUtcTimestamp(active.deliveredAtUtc)}
              className="font-mono text-xs tabular-nums text-muted-foreground"
            >
              {formatLocalTimestamp(active.deliveredAtUtc)}
            </span>
          ) : null}
          {isRetryable && onReplayDelivery ? (
            <Button
              type="button"
              size="xs"
              disabled={!canReplay}
              title={
                !canReplay
                  ? `Requires ${PlatformCapability.OPS_OPERATOR} (preview) / ${PlatformCapability.OPS_REPLAY_ADMIN} (execute)`
                  : 'Inspect or replay failed delivery with mandatory audit reason'
              }
              onClick={() => onReplayDelivery(active)}
              className="gap-1"
            >
              <RotateCcw aria-hidden="true" className="h-3 w-3" />
              <span>Replay Delivery</span>
            </Button>
          ) : null}
        </div>
      </div>

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <PayloadBodyBlock
          title="Request Sent"
          payload={scopedRequestInfo.displayed}
          badge={
            scopedRequestInfo.hasRecordSlice ? (
              <Badge variant="outline" className="text-xs">
                {showFullBatchRequest
                  ? `Full batch (${scopedRequestInfo.totalBatchItems} records)`
                  : 'Scoped to this record'}
              </Badge>
            ) : undefined
          }
          headerExtra={
            scopedRequestInfo.hasRecordSlice ? (
              <Button
                type="button"
                variant="ghost"
                size="xs"
                onClick={() => setShowFullBatchRequest((prev) => !prev)}
              >
                {showFullBatchRequest
                  ? 'Show this record only'
                  : `Show full batch payload (${scopedRequestInfo.totalBatchItems})`}
              </Button>
            ) : undefined
          }
          emptyText={
            active.outboundPayloadUri
              ? `Payload stored in object storage: ${active.outboundPayloadUri}`
              : 'No outbound request payload captured for this delivery.'
          }
        />

        <PayloadBodyBlock
          title="Destination Response"
          payload={active.responsePayloadJson}
          badge={
            active.httpStatusCode !== null ? (
              <StatusBadge
                label={`HTTP ${active.httpStatusCode}`}
                tone={mapOpsStatusTone(
                  active.httpStatusCode >= 200 && active.httpStatusCode < 300
                    ? DeliveryStatus.DELIVERED
                    : DeliveryStatus.FAILED,
                )}
              />
            ) : undefined
          }
          emptyText="No synchronous destination response body (Kafka broker ACK)."
        />
      </div>

      <TechnicalDetailsDisclosure
        label="Technical Details"
        summary={`${active.transport} · ${active.attemptCount ?? 1}x attempt · ${active.id.slice(0, 18)}`}
      >
        <ReadOnlyFieldGrid items={buildOutboundTechnicalFields(active)} />
      </TechnicalDetailsDisclosure>
    </section>
  );
}

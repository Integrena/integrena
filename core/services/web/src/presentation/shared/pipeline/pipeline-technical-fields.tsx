import {
  CopyableIdPill,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import type { DataRecordRawEventLineage, LineageDeliverySummary } from '../../../domain';
import type { ReadOnlyFieldItem } from '../ReadOnlyFieldGrid';
import { formatBytesCompact, formatInteger, mapOpsStatusTone } from '../status-mapping';
import { PayloadSourceBadge } from './PayloadSourceBadge';

export function buildInboundTechnicalFields(
  rawEvent: DataRecordRawEventLineage,
): readonly ReadOnlyFieldItem[] {
  return [
    {
      key: 'status',
      label: 'Ingest Status',
      value: <StatusBadge label={rawEvent.status} tone={mapOpsStatusTone(rawEvent.status)} />,
    },
    ...(rawEvent.quarantineReasonCode
      ? [{ key: 'quarantineReasonCode', label: 'Error Code', value: <span className="font-mono text-xs">{rawEvent.quarantineReasonCode}</span> }]
      : []),
    ...(rawEvent.payloadReadSource
      ? [
          {
            key: 'payloadSource',
            label: 'Payload Storage Tier',
            value: <PayloadSourceBadge source={rawEvent.payloadReadSource} />,
          },
        ]
      : []),
    {
      key: 'id',
      label: 'Inbound Audit ID',
      value: <CopyableIdPill value={rawEvent.id} truncateLength={26} />,
    },
    {
      key: 'eventType',
      label: 'Event Type / Topic',
      value: <span className="font-mono text-xs">{rawEvent.eventType}</span>,
    },
    {
      key: 'payloadBytes',
      label: 'Payload Size',
      value: (
        <span className="font-mono text-xs tabular-nums">
          {formatBytesCompact(rawEvent.payloadBytes)}
        </span>
      ),
    },
    {
      key: 'traceId',
      label: 'Trace ID',
      value: rawEvent.traceId ? (
        <CopyableIdPill value={rawEvent.traceId} truncateLength={26} />
      ) : (
        <span className="text-xs text-muted-foreground">—</span>
      ),
    },
    {
      key: 'correlationId',
      label: 'External Correlation ID',
      value: rawEvent.correlationId ? (
        <CopyableIdPill value={rawEvent.correlationId} truncateLength={26} />
      ) : (
        <span className="text-xs text-muted-foreground">—</span>
      ),
    },
    {
      key: 'processedAtUtc',
      label: 'Processed At',
      value: rawEvent.processedAtUtc ? (
        <span
          title={formatUtcTimestamp(rawEvent.processedAtUtc)}
          className="font-mono text-xs tabular-nums"
        >
          {formatLocalTimestamp(rawEvent.processedAtUtc)}
        </span>
      ) : (
        <span className="text-xs text-muted-foreground">—</span>
      ),
    },
    {
      key: 'payloadSha256',
      label: 'SHA-256 Digest',
      value: <CopyableIdPill value={rawEvent.payloadSha256} truncateLength={24} />,
    },
    ...(rawEvent.bronzeUri
      ? [
          {
            key: 'bronzeUri',
            label: 'Bronze Object URI',
            value: <CopyableIdPill value={rawEvent.bronzeUri} truncateLength={32} />,
          },
        ]
      : []),
    ...(rawEvent.sourceStreamRef
      ? [
          {
            key: 'sourceStreamRef',
            label: 'Source Stream Offset',
            value: <CopyableIdPill value={rawEvent.sourceStreamRef} truncateLength={32} />,
          },
        ]
      : []),
  ];
}

export function buildOutboundTechnicalFields(
  active: LineageDeliverySummary,
): readonly ReadOnlyFieldItem[] {
  return [
    {
      key: 'transport',
      label: 'Transport',
      value: <span className="font-mono text-xs">{active.transport}</span>,
    },
    {
      key: 'status',
      label: 'Delivery Status',
      value: <StatusBadge label={active.status} tone={mapOpsStatusTone(active.status)} />,
    },
    ...(active.errorCode
      ? [{ key: 'errorCode', label: 'Error Code', value: <span className="font-mono text-xs">{active.errorCode}</span> }]
      : []),
    ...(active.externalAckId
      ? [
          {
            key: 'externalAckId',
            label: 'External ACK ID',
            value: <CopyableIdPill value={active.externalAckId} truncateLength={28} />,
          },
        ]
      : []),
    ...(active.payloadReadSource
      ? [
          {
            key: 'payloadSource',
            label: 'Payload Storage Tier',
            value: <PayloadSourceBadge source={active.payloadReadSource} />,
          },
        ]
      : []),
    {
      key: 'id',
      label: 'Delivery ID',
      value: <CopyableIdPill value={active.id} truncateLength={26} />,
    },
    {
      key: 'attemptCount',
      label: 'Delivery Attempts',
      value: (
        <span className="font-mono text-xs tabular-nums">
          {active.attemptCount !== null && active.attemptCount !== undefined
            ? `${formatInteger(active.attemptCount)}x`
            : '—'}
        </span>
      ),
    },
    {
      key: 'recordCount',
      label: 'Records in Payload',
      value: (
        <span className="font-mono text-xs tabular-nums">
          {active.recordCount !== null && active.recordCount !== undefined
            ? formatInteger(active.recordCount)
            : '—'}
        </span>
      ),
    },
    ...(active.entityId
      ? [
          {
            key: 'entityRef',
            label: 'Entity Reference',
            value: (
              <span className="font-mono text-xs">
                {active.entityType ? `${active.entityType}: ` : ''}
                {active.entityId}
              </span>
            ),
          },
        ]
      : []),
    ...(active.traceId
      ? [
          {
            key: 'traceId',
            label: 'Trace ID',
            value: <CopyableIdPill value={active.traceId} truncateLength={26} />,
          },
        ]
      : []),
    ...(active.correlationId
      ? [
          {
            key: 'correlationId',
            label: 'External Correlation ID',
            value: <CopyableIdPill value={active.correlationId} truncateLength={26} />,
          },
        ]
      : []),
    ...(active.idempotencyKey
      ? [
          {
            key: 'idempotencyKey',
            label: 'Idempotency Key',
            value: <CopyableIdPill value={active.idempotencyKey} truncateLength={30} />,
          },
        ]
      : []),
    ...(active.createdAtUtc
      ? [
          {
            key: 'createdAtUtc',
            label: 'Created At',
            value: (
              <span
                title={formatUtcTimestamp(active.createdAtUtc)}
                className="font-mono text-xs tabular-nums"
              >
                {formatLocalTimestamp(active.createdAtUtc)}
              </span>
            ),
          },
        ]
      : []),
    ...(active.outboundPayloadUri
      ? [
          {
            key: 'outboundPayloadUri',
            label: 'Outbound Payload URI',
            value: <CopyableIdPill value={active.outboundPayloadUri} truncateLength={32} />,
          },
        ]
      : []),
  ];
}

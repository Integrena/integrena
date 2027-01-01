import {
  Badge,
  Button,
  CopyableIdPill,
  DataTableColumnHeader,
  StatusBadge,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { RotateCcw } from 'lucide-react';
import {
  type DataRecordRawEventLineage,
  isRawEventFailureStatus,
  type LineageDeliverySummary,
  type LineageGemEntry,
  PlatformCapability,
  ReplayStage,
  ReplayTargetType,
} from '../../../domain';
import {
  formatInteger,
  mapOpsStatusTone,
  type ReplaySeed,
} from '../../shared';

interface LineageColumnContext {
  readonly canOperate: boolean;
  readonly verifiedCorrelationId: string | null;
  readonly primaryTraceId: string | null;
  readonly onReplaySeed: (seed: ReplaySeed) => void;
}

export function buildLineageRawEventColumns({
  canOperate,
  verifiedCorrelationId,
  primaryTraceId,
  onReplaySeed,
}: LineageColumnContext): ColumnDef<DataRecordRawEventLineage>[] {
  return [
    {
      accessorKey: 'id',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Event ID" />,
      cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={22} />,
    },
    {
      accessorKey: 'sourceSystem',
      header: 'Source / Event Type',
      cell: ({ row }) => (
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="font-mono text-xs font-medium">{row.original.sourceSystem}</span>
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.eventType}
          </Badge>
        </div>
      ),
    },
    {
      accessorKey: 'status',
      header: 'Status',
      cell: ({ row }) => (
        <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
      ),
    },
    {
      accessorKey: 'payloadBytes',
      header: 'Payload',
      meta: { cellClassName: 'font-mono text-xs tabular-nums' },
      cell: ({ row }) => <span>{formatInteger(row.original.payloadBytes)} B</span>,
    },
    {
      accessorKey: 'payloadSha256',
      header: 'Payload SHA-256',
      cell: ({ row }) => <CopyableIdPill value={row.original.payloadSha256} truncateLength={14} />,
    },
    {
      id: 'actions',
      header: () => <span className="sr-only">Actions</span>,
      meta: { stopRowClick: true, cellClassName: 'text-right' },
      cell: ({ row }) => {
        const ev = row.original;
        const isQuarantined = isRawEventFailureStatus(ev.status);
        return (
          <Button
            type="button"
            variant="outline"
            size="xs"
            disabled={!canOperate}
            title={
              !canOperate ? `Requires ${PlatformCapability.OPS_OPERATOR} capability` : undefined
            }
            onClick={() =>
              onReplaySeed({
                targetId: ev.id,
                targetType: ReplayTargetType.RAW_EVENT,
                targetStage: isQuarantined ? ReplayStage.QUARANTINE : ReplayStage.INGRESS,
                correlationId: ev.correlationId ?? verifiedCorrelationId,
                originalTraceId: ev.traceId ?? primaryTraceId,
              })
            }
            className="gap-1"
          >
            <RotateCcw aria-hidden="true" className="h-3 w-3" />
            <span>Surgical Replay</span>
          </Button>
        );
      },
    },
  ];
}

export function buildLineageGemColumns(): ColumnDef<LineageGemEntry>[] {
  return [
    {
      accessorKey: 'externalSystem',
      header: 'External System / Entity',
      cell: ({ row }) => (
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="font-mono text-xs font-medium">{row.original.externalSystem}</span>
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.externalEntity}
          </Badge>
        </div>
      ),
    },
    {
      accessorKey: 'externalId',
      header: 'External ID',
      cell: ({ row }) => <CopyableIdPill value={row.original.externalId} truncateLength={22} />,
    },
    {
      accessorKey: 'entityType',
      header: 'Canonical Type',
      cell: ({ row }) => <span className="font-mono text-xs">{row.original.entityType}</span>,
    },
    {
      accessorKey: 'syncStatus',
      header: 'Sync Status',
      cell: ({ row }) => (
        <StatusBadge
          label={row.original.syncStatus}
          tone={mapOpsStatusTone(row.original.syncStatus)}
        />
      ),
    },
    {
      accessorKey: 'lifecycleState',
      header: 'State',
      cell: ({ row }) => (
        <Badge variant="secondary" className="font-mono text-xs">
          {row.original.lifecycleState}
        </Badge>
      ),
    },
  ];
}

export function buildLineageDeliveryColumns({
  canOperate,
  verifiedCorrelationId,
  primaryTraceId,
  onReplaySeed,
}: LineageColumnContext): ColumnDef<LineageDeliverySummary>[] {
  return [
    {
      accessorKey: 'id',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Delivery ID" />,
      cell: ({ row }) => <CopyableIdPill value={row.original.id} truncateLength={20} />,
    },
    {
      accessorKey: 'targetSystem',
      header: 'Target / Transport',
      cell: ({ row }) => (
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="font-mono text-xs font-medium">{row.original.targetSystem}</span>
          <Badge variant="outline" className="font-mono text-xs">
            {row.original.transport}
          </Badge>
        </div>
      ),
    },
    {
      accessorKey: 'status',
      header: 'Status',
      cell: ({ row }) => (
        <StatusBadge label={row.original.status} tone={mapOpsStatusTone(row.original.status)} />
      ),
    },
    {
      accessorKey: 'httpStatusCode',
      header: 'HTTP',
      meta: { cellClassName: 'font-mono text-xs tabular-nums' },
      cell: ({ row }) => row.original.httpStatusCode ?? '—',
    },
    {
      id: 'ackOrError',
      header: 'ACK / Error',
      cell: ({ row }) =>
        row.original.externalAckId ? (
          <CopyableIdPill value={row.original.externalAckId} prefixLabel="ACK" />
        ) : row.original.errorCode ? (
          <span className="font-mono text-xs font-semibold text-status-critical-fg">
            {row.original.errorCode}
          </span>
        ) : (
          <span className="text-xs text-muted-foreground">—</span>
        ),
    },
    {
      id: 'action',
      header: () => <span className="sr-only">Action</span>,
      meta: { stopRowClick: true, cellClassName: 'text-right' },
      cell: ({ row }) => (
        <Button
          type="button"
          variant="outline"
          size="xs"
          disabled={!canOperate}
          title={
            !canOperate ? `Requires ${PlatformCapability.OPS_OPERATOR} capability` : undefined
          }
          onClick={() =>
            onReplaySeed({
              targetId: row.original.id,
              targetType: ReplayTargetType.RECORD,
              targetStage: ReplayStage.EGRESS,
              correlationId: verifiedCorrelationId,
              originalTraceId: primaryTraceId,
            })
          }
          className="gap-1"
        >
          <RotateCcw aria-hidden="true" className="h-3 w-3" />
          <span>Replay Egress</span>
        </Button>
      ),
    },
  ];
}

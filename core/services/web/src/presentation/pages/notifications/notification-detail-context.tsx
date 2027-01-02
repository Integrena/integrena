import {
  CopyableIdPill,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
} from '@integrena/ui';
import { ArrowUpRight } from 'lucide-react';
import type { NotificationInboxItem } from '../../../domain';
import {
  type CockpitNavigateFn,
  type CockpitNavTarget,
  getCategoryBadgeClass,
  mapOpsStatusTone,
  type ReadOnlyFieldItem,
} from '../../shared';
import { CATEGORY_LABELS } from './notification-inbox-columns';

export function getDeepLinkActionLabel(target: CockpitNavTarget): string {
  switch (target.to) {
    case '/workflows':
    case '/workflows/$workflowId':
      return 'Open Trace';
    case '/quarantine':
      return 'Open in Quarantine';
    case '/explorer':
    case '/explorer/$entityKey/$recordId':
      return 'Open in Data Explorer';
    case '/connections':
    case '/connections/$connectionId':
      return 'Open Connection';
    case '/batches':
      return 'Open Batch';
    case '/extractions':
    case '/extractions/$jobId':
      return 'Open Extraction';
    case '/audit-log':
      return 'Open Audit Log';
    case '/policies':
      return 'Open Policies';
    default:
      return 'Inspect Source';
  }
}

export function buildNotificationContextFields(params: {
  readonly item: NotificationInboxItem;
  readonly deepTarget: CockpitNavTarget | null;
  readonly onNavigate: CockpitNavigateFn;
}): readonly ReadOnlyFieldItem[] {
  const { item, deepTarget, onNavigate } = params;
  return [
    {
      key: 'eventType',
      label: 'Event Type',
      value: <span className="font-mono text-xs">{item.eventType}</span>,
    },
    {
      key: 'sourceService',
      label: 'Source Service',
      value: <span className="font-mono text-xs">{item.sourceService}</span>,
    },
    {
      key: 'category',
      label: 'Category',
      value: (
        <span
          className={`inline-flex items-center whitespace-nowrap rounded-md border px-2 py-0.5 text-xs font-medium ${getCategoryBadgeClass(item.category)}`}
        >
          {CATEGORY_LABELS[item.category] ?? item.category}
        </span>
      ),
    },
    {
      key: 'severity',
      label: 'Severity',
      value: <StatusBadge label={item.severity} tone={mapOpsStatusTone(item.severity)} />,
    },
    {
      key: 'id',
      label: 'Alert ID',
      value: <CopyableIdPill value={item.id} truncateLength={24} />,
    },
    {
      key: 'dedupKey',
      label: 'Deduplication Key',
      value: <CopyableIdPill value={item.dedupKey} truncateLength={26} />,
    },
    {
      key: 'traceId',
      label: 'Trace ID',
      value: item.traceId ? (
        <CopyableIdPill value={item.traceId} truncateLength={26} />
      ) : (
        <span className="text-muted-foreground">—</span>
      ),
    },
    {
      key: 'correlationId',
      label: 'External Correlation ID',
      value: item.correlationId ? (
        <CopyableIdPill value={item.correlationId} truncateLength={26} />
      ) : (
        <span className="text-muted-foreground">—</span>
      ),
    },
    {
      key: 'deepLink',
      label: 'Linked Resolution Target',
      value: deepTarget ? (
        <button
          type="button"
          onClick={() => onNavigate(deepTarget)}
          className="inline-flex items-center gap-1 text-sm font-medium text-brand-ink underline-offset-2 hover:underline"
        >
          <span>{getDeepLinkActionLabel(deepTarget)}</span>
          <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
        </button>
      ) : (
        <span className="text-muted-foreground">—</span>
      ),
    },
    {
      key: 'createdLocal',
      label: 'Created (Local)',
      value: <span className="tabular-nums">{formatLocalTimestamp(item.createdAt)}</span>,
    },
    {
      key: 'createdUtc',
      label: 'Created (UTC)',
      value: (
        <span className="font-mono text-xs tabular-nums">
          {formatUtcTimestamp(item.createdAt)}
        </span>
      ),
    },
    {
      key: 'readAt',
      label: 'Read',
      value: item.readAt ? (
        <span className="tabular-nums">{formatLocalTimestamp(item.readAt)}</span>
      ) : (
        <span className="text-muted-foreground">Unread</span>
      ),
    },
    {
      key: 'acknowledgedAt',
      label: 'Acknowledged',
      value: item.acknowledgedAt ? (
        <span className="tabular-nums">{formatLocalTimestamp(item.acknowledgedAt)}</span>
      ) : (
        <span className="text-muted-foreground">Not acknowledged</span>
      ),
    },
  ];
}

import { Button } from '@integrena/ui';
import { ArrowUpRight, Check, CheckCheck, RefreshCw } from 'lucide-react';
import React from 'react';
import type { NotificationInboxItem } from '../../../domain';
import type { CockpitNavigateFn, CockpitNavTarget } from '../../shared';
import { getDeepLinkActionLabel } from './notification-detail-context';

export interface NotificationDetailHeaderActionsProps {
  readonly item: NotificationInboxItem | undefined;
  readonly deepTarget: CockpitNavTarget | null;
  readonly trimmedId: string;
  readonly isRefreshing: boolean;
  readonly isMarkingRead: boolean;
  readonly isAcknowledging: boolean;
  readonly onRefresh: () => void;
  readonly onMarkRead: (id: string) => void;
  readonly onAcknowledge: (id: string) => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function NotificationDetailHeaderActions({
  item,
  deepTarget,
  trimmedId,
  isRefreshing,
  isMarkingRead,
  isAcknowledging,
  onRefresh,
  onMarkRead,
  onAcknowledge,
  onNavigate,
}: NotificationDetailHeaderActionsProps): React.JSX.Element {
  return (
    <>
      <Button
        type="button"
        variant="outline"
        size="sm"
        className="h-8 gap-1.5 text-xs"
        disabled={isRefreshing || !trimmedId}
        onClick={onRefresh}
      >
        <RefreshCw
          aria-hidden="true"
          className={`h-3.5 w-3.5 ${isRefreshing ? 'animate-spin' : ''}`}
        />
        <span>Refresh</span>
      </Button>
      {item && !item.isRead ? (
        <Button
          type="button"
          variant="outline"
          size="sm"
          className="h-8 gap-1.5 text-xs"
          disabled={isMarkingRead}
          onClick={() => onMarkRead(item.id)}
        >
          <Check aria-hidden="true" className="h-3.5 w-3.5" />
          <span>Mark Read</span>
        </Button>
      ) : null}
      {item && !item.acknowledgedAt ? (
        <Button
          type="button"
          variant="outline"
          size="sm"
          className="h-8 gap-1.5 text-xs"
          disabled={isAcknowledging}
          onClick={() => onAcknowledge(item.id)}
        >
          <CheckCheck aria-hidden="true" className="h-3.5 w-3.5" />
          <span>Acknowledge</span>
        </Button>
      ) : null}
      {deepTarget ? (
        <Button
          type="button"
          size="sm"
          className="h-8 gap-1.5 text-xs"
          onClick={() => onNavigate(deepTarget)}
        >
          <span>{getDeepLinkActionLabel(deepTarget)}</span>
          <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
        </Button>
      ) : null}
    </>
  );
}

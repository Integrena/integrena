import {
  Button,
  Popover,
  PopoverContent,
  PopoverTrigger,
  Skeleton,
  StatusBadge,
} from '@integrena/ui';
import { Bell, CheckCheck } from 'lucide-react';
import React, { useState } from 'react';
import {
  useMarkAllNotificationsRead,
  useNotificationInbox,
} from '../../application';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  mapOpsStatusTone,
  parseCockpitDeepLink,
  stripSeverityPrefix,
} from '../shared';

export interface NotificationBellPopoverProps {
  readonly unreadCount: number;
  readonly onNavigate: CockpitNavigateFn;
}

export function NotificationBellPopover({
  unreadCount,
  onNavigate,
}: NotificationBellPopoverProps): React.JSX.Element {
  const [bellOpen, setBellOpen] = useState(false);
  const recentInbox = useNotificationInbox(
    { limit: 5, offset: 0 },
    { enabled: bellOpen },
  );
  const markAllRead = useMarkAllNotificationsRead();

  return (
    <Popover open={bellOpen} onOpenChange={setBellOpen}>
      <PopoverTrigger asChild>
        <Button
          type="button"
          variant="ghost"
          size="icon"
          aria-label={
            unreadCount > 0 ? `Notifications (${unreadCount} unread)` : 'Notifications'
          }
          className="relative h-8 w-8"
        >
          <Bell aria-hidden="true" className="h-4 w-4" />
          {unreadCount > 0 ? (
            <span className="absolute -right-0.5 -top-0.5 flex h-4 min-w-4 items-center justify-center rounded-full bg-destructive px-1 text-xs font-semibold text-destructive-foreground">
              {unreadCount > 99 ? '99+' : unreadCount}
            </span>
          ) : null}
        </Button>
      </PopoverTrigger>
      <PopoverContent align="end" className="w-80 p-0">
        <div className="flex items-center justify-between border-b border-border px-3 py-2.5">
          <span className="text-xs font-semibold">Notifications</span>
          <div className="flex items-center gap-1">
            {unreadCount > 0 ? (
              <Button
                type="button"
                variant="ghost"
                size="sm"
                className="h-7 gap-1 px-2 text-xs"
                disabled={markAllRead.isPending}
                onClick={() => markAllRead.mutate()}
              >
                <CheckCheck aria-hidden="true" className="h-3 w-3" />
                {markAllRead.isPending ? 'Marking…' : 'Mark all read'}
              </Button>
            ) : null}
          </div>
        </div>
        <div className="max-h-72 divide-y divide-border overflow-y-auto">
          {recentInbox.isLoading ? (
            <div className="space-y-2 p-3">
              <Skeleton className="h-10 w-full" />
              <Skeleton className="h-10 w-full" />
            </div>
          ) : recentInbox.problem ? (
            <div className="p-2">
              <ApiProblemBanner
                problem={recentInbox.problem}
                titlePrefix="Unable to Load Alerts"
                onRetry={() => void recentInbox.refetch()}
              />
            </div>
          ) : (recentInbox.data?.items ?? []).length === 0 ? (
            <div className="p-4 text-center text-xs text-muted-foreground">
              No operational alerts yet.
            </div>
          ) : (
            (recentInbox.data?.items ?? []).map((item) => (
              <button
                key={item.id}
                type="button"
                onClick={() => {
                  setBellOpen(false);
                  const deepTarget = parseCockpitDeepLink(item.deepLinkPath);
                  onNavigate(deepTarget ?? { to: '/notifications' });
                }}
                className={`flex w-full flex-col gap-0.5 px-3 py-2.5 text-left transition-colors hover:bg-muted/60 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring ${
                  item.isRead ? 'opacity-70' : 'bg-accent/20'
                }`}
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="truncate text-xs font-medium text-foreground">
                    {stripSeverityPrefix(item.title)}
                  </span>
                  <StatusBadge
                    tone={mapOpsStatusTone(item.severity)}
                    label={item.severity}
                    className="shrink-0"
                  />
                </div>
                <p className="line-clamp-2 text-xs text-muted-foreground">{item.body}</p>
              </button>
            ))
          )}
        </div>
        <div className="border-t border-border p-2">
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-7 w-full text-xs"
            onClick={() => {
              setBellOpen(false);
              onNavigate({ to: '/notifications' });
            }}
          >
            Open Notification Center
          </Button>
        </div>
      </PopoverContent>
    </Popover>
  );
}

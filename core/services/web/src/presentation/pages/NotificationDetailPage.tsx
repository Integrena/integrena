import {
  Alert,
  AlertDescription,
  AlertTitle,
  DataTable,
  FormSection,
  formatLocalTimestamp,
  formatRelativeTime,
  PageHeader,
  Skeleton,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import { AlertTriangle, Layers, Send } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useAcknowledgeNotification,
  useMarkNotificationRead,
  useNotificationDeliveries,
  useNotificationDetail,
  useOperatorSession,
  useRetryNotificationDelivery,
} from '../../application';
import { canOperateCockpit, type NotificationDeliveryItem } from '../../domain';
import {
  ApiProblemBanner,
  AuditedActionDialog,
  type CockpitNavigateFn,
  mapOpsStatusTone,
  parseCockpitDeepLink,
  ReadOnlyFieldGrid,
  stripSeverityPrefix,
} from '../shared';
import { buildNotificationDeliveryColumns } from './notifications/notification-delivery-columns';
import { buildNotificationContextFields } from './notifications/notification-detail-context';
import { NotificationDetailHeaderActions } from './notifications/NotificationDetailHeaderActions';

export interface NotificationDetailPageProps {
  readonly notificationId: string;
  readonly onNavigate: CockpitNavigateFn;
}

export function NotificationDetailPage({
  notificationId,
  onNavigate,
}: NotificationDetailPageProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const trimmedId = notificationId.trim();

  const detailQuery = useNotificationDetail(trimmedId);
  const deliveriesQuery = useNotificationDeliveries({
    notificationId: trimmedId || undefined,
    limit: 50,
    offset: 0,
  });

  const markRead = useMarkNotificationRead();
  const acknowledge = useAcknowledgeNotification();
  const retryMutation = useRetryNotificationDelivery();
  const [retryTarget, setRetryTarget] = useState<NotificationDeliveryItem | null>(null);

  const item = detailQuery.data;
  const deliveries = deliveriesQuery.data?.items ?? [];
  const cleanTitle = item ? stripSeverityPrefix(item.title) : 'Notification Detail';
  const deepTarget = item ? parseCockpitDeepLink(item.deepLinkPath) : null;

  const isRefreshing = detailQuery.isFetching || deliveriesQuery.isFetching;

  const contextFields = useMemo(
    () => (item ? buildNotificationContextFields({ item, deepTarget, onNavigate }) : []),
    [deepTarget, item, onNavigate],
  );

  const deliveryColumns = useMemo(
    () =>
      buildNotificationDeliveryColumns({
        canOperate,
        onRequestRetry: (d) => {
          retryMutation.reset();
          setRetryTarget(d);
        },
      }),
    [canOperate, retryMutation],
  );

  return (
    <div className="space-y-6">
      <PageHeader
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            <span>{cleanTitle}</span>
            {item ? (
              <>
                <StatusBadge label={item.severity} tone={mapOpsStatusTone(item.severity)} />
                {item.acknowledgedAt ? (
                  <StatusBadge label="Acknowledged" tone={StatusTone.HEALTHY} />
                ) : !item.isRead ? (
                  <span className="inline-flex items-center gap-1.5 rounded-md border border-primary/25 bg-primary/10 px-2 py-0.5 text-xs font-medium text-brand-ink">
                    <span aria-hidden="true" className="h-1.5 w-1.5 rounded-full bg-primary" />
                    Unread
                  </span>
                ) : null}
              </>
            ) : null}
          </span>
        }
        description={
          item
            ? `${formatRelativeTime(item.createdAt)} · ${formatLocalTimestamp(item.createdAt)} · ${item.sourceService}`
            : undefined
        }
        backButton={{
          label: 'Back to Notifications',
          onClick: () => onNavigate({ to: '/notifications' }),
        }}
        actions={
          <NotificationDetailHeaderActions
            item={item}
            deepTarget={deepTarget}
            trimmedId={trimmedId}
            isRefreshing={isRefreshing}
            isMarkingRead={markRead.isPending}
            isAcknowledging={acknowledge.isPending}
            onRefresh={() => {
              void detailQuery.refetch();
              void deliveriesQuery.refetch();
            }}
            onMarkRead={(id) => markRead.mutate(id)}
            onAcknowledge={(id) => acknowledge.mutate(id)}
            onNavigate={onNavigate}
          />
        }
      />

      <ApiProblemBanner
        problem={detailQuery.problem}
        titlePrefix="Unable to Load Notification"
        onRetry={() => void detailQuery.refetch()}
      />

      {!trimmedId ? (
        <Alert variant="destructive">
          <AlertTriangle aria-hidden="true" className="h-4 w-4" />
          <AlertTitle>Invalid Notification Identifier</AlertTitle>
          <AlertDescription>Return to Notifications to select a valid alert.</AlertDescription>
        </Alert>
      ) : detailQuery.isLoading ? (
        <div className="space-y-4">
          <Skeleton className="h-28 w-full rounded-lg" />
          <Skeleton className="h-44 w-full rounded-lg" />
        </div>
      ) : item ? (
        <div className="space-y-6">
          <FormSection title="Alert Details">
            <div className="space-y-3">
              <p className="text-sm leading-relaxed text-foreground">{item.body}</p>
              {item.suppressedCount > 0 ? (
                <div className="flex items-center gap-2.5 rounded-md border border-border bg-muted/40 px-3.5 py-2.5 text-xs text-muted-foreground">
                  <Layers aria-hidden="true" className="h-4 w-4 shrink-0 text-muted-foreground" />
                  <span>
                    <strong className="font-semibold text-foreground">
                      +{item.suppressedCount}
                    </strong>{' '}
                    duplicate alert{item.suppressedCount === 1 ? '' : 's'} coalesced during the
                    deduplication cooldown window.
                  </span>
                </div>
              ) : null}
            </div>
          </FormSection>

          <FormSection title="Event Context">
            <ReadOnlyFieldGrid items={contextFields} />
          </FormSection>

          <FormSection title={`Channel Deliveries (${deliveries.length})`}>
            <ApiProblemBanner
              problem={deliveriesQuery.problem}
              titlePrefix="Unable to Load Channel Deliveries"
              onRetry={() => void deliveriesQuery.refetch()}
            />
            <DataTable
              variant="grid"
              density="comfortable"
              maxHeight="none"
              columns={deliveryColumns}
              data={deliveries}
              getRowId={(d) => d.id}
              isLoading={deliveriesQuery.isLoading}
              ariaLabel="Notification channel deliveries"
              emptyIcon={<Send aria-hidden="true" className="h-5 w-5" />}
              emptyTitle="No external channel deliveries recorded for this alert"
            />
          </FormSection>
        </div>
      ) : null}

      <AuditedActionDialog
        open={retryTarget !== null}
        onOpenChange={(open) => {
          if (!open) setRetryTarget(null);
        }}
        title="Retry Channel Delivery"
        description="Re-dispatches this failed notification delivery through the Temporal dispatch worker."
        targetLabel="Delivery ID"
        targetId={retryTarget?.id ?? ''}
        confirmLabel="Confirm Retry"
        isPending={retryMutation.isPending}
        problem={retryMutation.data && !retryMutation.data.ok ? retryMutation.data.error : null}
        onConfirm={async ({ reason }) => {
          if (!retryTarget) return false;
          const res = await retryMutation.mutateAsync({ deliveryId: retryTarget.id, reason });
          return res.ok;
        }}
      />
    </div>
  );
}

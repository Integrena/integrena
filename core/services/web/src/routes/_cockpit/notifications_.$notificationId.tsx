import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { NotificationDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function NotificationDetailRouteComponent(): React.JSX.Element {
  const { notificationId } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  return (
    <NotificationDetailPage
      key={notificationId}
      notificationId={notificationId}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute('/_cockpit/notifications_/$notificationId')({
  component: NotificationDetailRouteComponent,
});

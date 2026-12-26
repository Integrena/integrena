import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { CalendarPage } from '../../presentation/pages';

function CalendarRouteComponent(): React.JSX.Element {
  return <CalendarPage />;
}

export const Route = createFileRoute('/_cockpit/calendar')({
  component: CalendarRouteComponent,
});

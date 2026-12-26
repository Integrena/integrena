import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { PoliciesPage } from '../../presentation/pages';

function PoliciesRouteComponent(): React.JSX.Element {
  return <PoliciesPage />;
}

export const Route = createFileRoute('/_cockpit/policies')({
  component: PoliciesRouteComponent,
});

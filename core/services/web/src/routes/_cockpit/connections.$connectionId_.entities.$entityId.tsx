import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { EntityDetailPage } from '../../presentation/pages';
import type { EntityDetailTab } from '../../presentation/shared';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

export interface EntityDetailSearch {
  readonly tab?: EntityDetailTab;
}

function parseEntityTab(raw: unknown): EntityDetailTab | undefined {
  if (
    raw === 'data' ||
    raw === 'schema' ||
    raw === 'runs' ||
    raw === 'events' ||
    raw === 'quarantine' ||
    raw === 'settings'
  ) {
    return raw;
  }
  return undefined;
}

function EntityDetailRouteComponent(): React.JSX.Element {
  const { connectionId, entityId } = Route.useParams();
  const { tab } = Route.useSearch();
  const onNavigate = useCockpitNavigate();
  return (
    <EntityDetailPage
      connectionId={connectionId}
      entityId={entityId}
      initialTab={tab}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute('/_cockpit/connections/$connectionId_/entities/$entityId')({
  validateSearch: (search: Record<string, unknown>): EntityDetailSearch => {
    const tab = parseEntityTab(search['tab']);
    return tab ? { tab } : {};
  },
  component: EntityDetailRouteComponent,
});

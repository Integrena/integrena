import { TabsList, TabsTrigger } from '@integrena/ui';
import { AlertTriangle, Database, History, Radio, Settings2, Table2 } from 'lucide-react';
import React from 'react';
import { formatInteger } from '../../../shared';

export interface EntityDetailTabBarProps {
  readonly isWebhookStream: boolean;
  readonly entityTotalCount: number;
  readonly runsCount: number;
  readonly inboundEventsTotal: number;
  readonly quarantinedEventsTotal: number;
  readonly schemaFieldCount: number;
}

export function EntityDetailTabBar({
  isWebhookStream,
  entityTotalCount,
  runsCount,
  inboundEventsTotal,
  quarantinedEventsTotal,
  schemaFieldCount,
}: EntityDetailTabBarProps): React.JSX.Element {
  return (
    <TabsList variant="underline">
      <TabsTrigger value="data" variant="underline" className="gap-1.5">
        <Database aria-hidden="true" className="h-4 w-4" />
        <span>Data ({formatInteger(entityTotalCount)})</span>
      </TabsTrigger>
      {isWebhookStream ? (
        <>
          <TabsTrigger value="events" variant="underline" className="gap-1.5">
            <Radio aria-hidden="true" className="h-4 w-4" />
            <span>Inbound Events ({formatInteger(inboundEventsTotal)})</span>
          </TabsTrigger>
          <TabsTrigger value="quarantine" variant="underline" className="gap-1.5">
            <AlertTriangle
              aria-hidden="true"
              className={`h-4 w-4 ${quarantinedEventsTotal > 0 ? 'text-status-warning-fg' : ''}`}
            />
            <span>Quarantine ({formatInteger(quarantinedEventsTotal)})</span>
          </TabsTrigger>
        </>
      ) : (
        <TabsTrigger value="runs" variant="underline" className="gap-1.5">
          <History aria-hidden="true" className="h-4 w-4" />
          <span>Runs ({runsCount})</span>
        </TabsTrigger>
      )}
      <TabsTrigger value="schema" variant="underline" className="gap-1.5">
        <Table2 aria-hidden="true" className="h-4 w-4" />
        <span>Schema ({schemaFieldCount})</span>
      </TabsTrigger>
      <TabsTrigger value="settings" variant="underline" className="gap-1.5">
        <Settings2 aria-hidden="true" className="h-4 w-4" />
        <span>Settings &amp; Watermark</span>
      </TabsTrigger>
    </TabsList>
  );
}

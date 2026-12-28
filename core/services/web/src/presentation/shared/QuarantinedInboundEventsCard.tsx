import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@integrena/ui';
import { AlertTriangle } from 'lucide-react';
import React, { useState } from 'react';
import type { DataRecordRawEventLineage } from '../../domain';
import { InboundEventAuditRow } from './InboundEventAuditRow';

export interface QuarantinedInboundEventsCardProps {
  readonly events: readonly DataRecordRawEventLineage[];
  readonly description?: string;
  readonly onOpenPipeline?: (traceId: string) => void;
}

export function QuarantinedInboundEventsCard({
  events,
  description = 'Inbound webhook payloads isolated during validation so valid events in the stream continue syncing cleanly.',
  onOpenPipeline,
}: QuarantinedInboundEventsCardProps): React.JSX.Element {
  const [expandedIds, setExpandedIds] = useState<Readonly<Record<string, boolean>>>(() =>
    events.length === 1 && events[0] ? { [events[0].id]: true } : {},
  );

  const toggleExpanded = (id: string): void => {
    setExpandedIds((prev) => ({ ...prev, [id]: !prev[id] }));
  };

  return (
    <Card>
      <CardHeader className="pb-3">
        <CardTitle className="flex items-center gap-2 text-base">
          <AlertTriangle aria-hidden="true" className="h-4 w-4 text-status-warning-fg" />
          <span>Quarantined Inbound Events ({events.length})</span>
        </CardTitle>
        <CardDescription>{description}</CardDescription>
      </CardHeader>
      <CardContent className="space-y-3">
        {events.map((ev) => (
          <InboundEventAuditRow
            key={ev.id}
            event={ev}
            variant="quarantine"
            isOpen={Boolean(expandedIds[ev.id])}
            onToggle={() => toggleExpanded(ev.id)}
            onOpenPipeline={onOpenPipeline}
          />
        ))}
      </CardContent>
    </Card>
  );
}

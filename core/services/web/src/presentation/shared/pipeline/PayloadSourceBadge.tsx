import { Badge } from '@integrena/ui';
import React from 'react';

const SOURCE_LABELS: Record<string, { readonly label: string; readonly title: string }> = {
  HOT_KAFKA_SEEK: {
    label: 'Live Buffer',
    title: 'Hydrated on-demand from the live Kafka audit buffer (hot tier)',
  },
  COLD_OBJECT_RANGE: {
    label: 'Archived Bundle',
    title: 'Hydrated via O(1) compressed byte-range read from archived .igb object storage',
  },
  COLD_OBJECT_FULL: {
    label: 'Bronze Object',
    title: 'Hydrated from Bronze object storage artifact',
  },
  INLINE_DB: {
    label: 'Inline Audit',
    title: 'Stored inline in the audit ledger',
  },
};

export function PayloadSourceBadge({
  source,
}: {
  readonly source: string | null | undefined;
}): React.JSX.Element | null {
  if (!source) return null;
  const meta = SOURCE_LABELS[source];
  if (!meta) return null;
  return (
    <Badge variant="outline" title={meta.title} className="font-mono text-xs">
      {meta.label}
    </Badge>
  );
}

import { Button } from '@integrena/ui';
import { ArrowRight } from 'lucide-react';
import React from 'react';
import type { DataEntityColumn } from '../../domain';
import { formatRecordValueNode } from './ReadOnlyFieldGrid';

export interface EntityRecordInlinePreviewProps {
  readonly columns: readonly DataEntityColumn[];
  readonly row: Readonly<Record<string, unknown>>;
  readonly actionLabel: string;
  readonly onOpenDetail: () => void;
}

export function EntityRecordInlinePreview({
  columns,
  row,
  actionLabel,
  onOpenDetail,
}: EntityRecordInlinePreviewProps): React.JSX.Element {
  const seen = new Set<string>();
  const fields: { readonly key: string; readonly label: string; readonly value: React.ReactNode }[] =
    columns.map((col) => {
      seen.add(col.key);
      return {
        key: col.key,
        label: col.label,
        value: formatRecordValueNode(row[col.key], col.dataType),
      };
    });

  for (const [key, val] of Object.entries(row)) {
    if (key === 'id' || seen.has(key)) continue;
    fields.push({
      key,
      label: key.replaceAll('_', ' ').replace(/\b\w/g, (ch) => ch.toUpperCase()),
      value: formatRecordValueNode(val),
    });
  }

  return (
    <div className="border-t border-border/60 bg-muted/25 px-6 py-5">
      <div className="mb-4 flex items-center justify-between gap-3">
        <span className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">
          Record Fields ({fields.length})
        </span>
        <Button
          type="button"
          variant="outline"
          size="xs"
          onClick={onOpenDetail}
          className="h-7 gap-1.5 rounded-lg bg-card text-xs font-medium shadow-2xs"
        >
          <span>{actionLabel}</span>
          <ArrowRight aria-hidden="true" className="h-3.5 w-3.5" />
        </Button>
      </div>
      <dl className="grid grid-cols-1 gap-x-6 gap-y-3.5 sm:grid-cols-2 lg:grid-cols-4">
        {fields.map((field) => (
          <div key={field.key} className="min-w-0 space-y-1">
            <dt className="truncate text-xs font-medium text-muted-foreground">{field.label}</dt>
            <dd className="break-words text-sm text-foreground">{field.value}</dd>
          </div>
        ))}
      </dl>
    </div>
  );
}

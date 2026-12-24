import {
  Badge,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Lock } from 'lucide-react';
import React from 'react';
import { type DataEntityColumn, EntityColumnDataType } from '../../domain';
import { mapOpsStatusTone } from './status-mapping';

const STICKY_PK_HEADER_CLASS =
  'sticky left-0 z-20 bg-muted shadow-[1px_0_0_0_var(--border)]';
const STICKY_PK_CELL_CLASS =
  'sticky left-0 z-[1] bg-card group-hover:bg-muted shadow-[1px_0_0_0_var(--border)]';

function EmptyCell(): React.JSX.Element {
  return <span className="font-mono text-xs text-muted-foreground">—</span>;
}

function renderCellBySchema(value: unknown, col: DataEntityColumn): React.JSX.Element {
  if (value === null || value === undefined || value === '') {
    return <EmptyCell />;
  }

  if (col.primary) {
    return (
      <span className="font-mono text-sm font-semibold text-foreground">{String(value)}</span>
    );
  }

  if (col.dataType === EntityColumnDataType.BOOLEAN && typeof value === 'boolean') {
    return (
      <StatusBadge
        label={value ? 'Yes' : 'No'}
        tone={value ? StatusTone.HEALTHY : StatusTone.NEUTRAL}
      />
    );
  }

  if (col.dataType === EntityColumnDataType.BADGE) {
    const label = String(value);
    return <StatusBadge label={label} tone={mapOpsStatusTone(label)} />;
  }

  if (col.dataType === EntityColumnDataType.ENUM) {
    return (
      <Badge variant="outline" className="font-mono text-xs font-normal text-muted-foreground">
        {String(value)}
      </Badge>
    );
  }

  if (
    col.dataType === EntityColumnDataType.NUMBER ||
    col.dataType === EntityColumnDataType.INTEGER
  ) {
    const num = typeof value === 'number' ? value : Number(String(value));
    if (Number.isFinite(num)) {
      return (
        <span className="font-mono text-sm tabular-nums text-foreground">
          {num.toLocaleString(
            undefined,
            col.dataType === EntityColumnDataType.INTEGER
              ? { maximumFractionDigits: 0 }
              : { maximumFractionDigits: 4 },
          )}
        </span>
      );
    }
  }

  if (col.dataType === EntityColumnDataType.TIMESTAMP) {
    const raw = String(value);
    return (
      <span
        title={formatUtcTimestamp(raw)}
        className="font-mono text-xs tabular-nums text-foreground"
      >
        {formatLocalTimestamp(raw)}
      </span>
    );
  }

  if (typeof value === 'boolean') {
    return <span className="text-sm text-foreground">{value ? 'Yes' : 'No'}</span>;
  }

  if (typeof value === 'object') {
    const raw = JSON.stringify(value);
    return (
      <span
        className="block max-w-56 truncate font-mono text-xs text-muted-foreground"
        title={raw}
      >
        {raw}
      </span>
    );
  }

  return (
    <span className={col.pii ? 'font-mono text-sm text-foreground' : 'text-sm text-foreground'}>
      {String(value)}
    </span>
  );
}

export function buildEntityRecordColumns(
  columns: readonly DataEntityColumn[],
  piiMasked: boolean,
): ColumnDef<Readonly<Record<string, unknown>>>[] {
  const visibleSchemaCols = columns.filter((col) => !col.hiddenByDefault);
  return visibleSchemaCols.map((col, idx) => {
    const isSticky = col.primary || (idx === 0 && !visibleSchemaCols.some((c) => c.primary));
    const isRightAligned =
      col.dataType === EntityColumnDataType.NUMBER ||
      col.dataType === EntityColumnDataType.INTEGER;

    return {
      id: col.key,
      accessorFn: (row) => row[col.key],
      header: () => (
        <div className="inline-flex items-center gap-1.5">
          <span>{col.label}</span>
          {col.primary ? (
            <span className="rounded bg-primary/10 px-1.5 py-0.5 font-mono text-xs font-medium text-brand-ink">
              PK
            </span>
          ) : null}
          {col.pii && piiMasked ? (
            <Lock
              role="img"
              aria-label="Masked protected field"
              className="h-3 w-3 text-status-warning-fg"
            />
          ) : null}
        </div>
      ),
      meta: {
        ...(isSticky
          ? {
              headerClassName: STICKY_PK_HEADER_CLASS,
              cellClassName: STICKY_PK_CELL_CLASS,
            }
          : {}),
        ...(!isSticky && isRightAligned
          ? { headerClassName: 'text-right', cellClassName: 'text-right' }
          : {}),
      },
      cell: ({ row }) => renderCellBySchema(row.original[col.key], col),
    };
  });
}

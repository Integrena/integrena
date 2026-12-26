import {
  Badge,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatUtcTimestamp,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { ChevronDown, ChevronRight, Lock } from 'lucide-react';
import React from 'react';
import { type DataEntityColumn, EntityColumnDataType } from '../../domain';
import { getCategoryBadgeClass } from './category-badge';
import { mapOpsStatusTone } from './status-mapping';

export const DEFAULT_VISIBLE_COLUMN_LIMIT = 5;

function EmptyCell(): React.JSX.Element {
  return <span className="text-sm text-muted-foreground/60">—</span>;
}

export function resolveDefaultVisibleColumnKeys(
  columns: readonly DataEntityColumn[],
  maxColumns: number = DEFAULT_VISIBLE_COLUMN_LIMIT,
): readonly string[] {
  const nonHidden = columns.filter((col) => !col.hiddenByDefault);
  const source = nonHidden.length > 0 ? nonHidden : columns;
  const primaryCols = source.filter((col) => col.primary);
  const nonPrimary = source.filter((col) => !col.primary);
  const ordered = [...primaryCols, ...nonPrimary];
  return ordered.slice(0, Math.max(1, maxColumns)).map((col) => col.key);
}

function renderCellBySchema(
  value: unknown,
  col: DataEntityColumn,
  emphasis: 'body' | 'subtle',
): React.JSX.Element {
  if (value === null || value === undefined || value === '') {
    return <EmptyCell />;
  }

  if (col.primary) {
    return (
      <span className="text-sm font-semibold tabular-nums text-brand-ink decoration-brand-ink/40 underline-offset-2 group-hover:underline">
        {String(value)}
      </span>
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
    const label = String(value);
    return (
      <Badge
        variant="outline"
        className={`rounded-md border font-medium text-[0.6875rem] ${getCategoryBadgeClass(label)}`}
      >
        {label}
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
        <span className="text-sm tabular-nums text-foreground">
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
        className="font-mono text-xs tabular-nums text-muted-foreground"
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
        className="block max-w-52 truncate font-mono text-xs text-muted-foreground"
        title={raw}
      >
        {raw}
      </span>
    );
  }

  return (
    <span
      className={
        emphasis === 'body'
          ? 'block max-w-sm truncate text-sm font-medium text-foreground tabular-nums'
          : 'block max-w-sm truncate text-sm font-normal text-muted-foreground tabular-nums'
      }
      title={String(value)}
    >
      {String(value)}
    </span>
  );
}

export function buildEntityRecordColumns(
  columns: readonly DataEntityColumn[],
  piiMasked: boolean,
  options?: {
    readonly visibleColumnKeys?: ReadonlySet<string>;
    readonly enableRowExpand?: boolean;
  },
): ColumnDef<Readonly<Record<string, unknown>>>[] {
  const activeCols = options?.visibleColumnKeys
    ? columns.filter((col) => options.visibleColumnKeys?.has(col.key))
    : columns.filter((col) => !col.hiddenByDefault);

  const firstBodyTextKey = activeCols.find(
    (col) =>
      !col.primary &&
      col.dataType !== EntityColumnDataType.BADGE &&
      col.dataType !== EntityColumnDataType.ENUM &&
      col.dataType !== EntityColumnDataType.BOOLEAN &&
      col.dataType !== EntityColumnDataType.TIMESTAMP,
  )?.key;

  const dataCols: ColumnDef<Readonly<Record<string, unknown>>>[] = activeCols.map((col) => {
    const isRightAligned =
      col.dataType === EntityColumnDataType.NUMBER ||
      col.dataType === EntityColumnDataType.INTEGER;
    const emphasis: 'body' | 'subtle' = col.key === firstBodyTextKey ? 'body' : 'subtle';

    return {
      id: col.key,
      accessorFn: (row) => row[col.key],
      header: ({ column }) => (
        <div
          className={`inline-flex items-center gap-1.5 ${isRightAligned ? 'ml-auto justify-end' : ''}`}
        >
          <DataTableColumnHeader
            column={column}
            title={col.label}
            align={isRightAligned ? 'right' : 'left'}
          />
          {col.pii && piiMasked ? (
            <Lock
              role="img"
              aria-label="Masked protected field"
              className="h-3 w-3 text-status-warning-fg"
            />
          ) : null}
        </div>
      ),
      meta: isRightAligned
        ? { headerClassName: 'text-right', cellClassName: 'text-right' }
        : undefined,
      cell: ({ row }) => renderCellBySchema(row.original[col.key], col, emphasis),
    };
  });

  const actionCol: ColumnDef<Readonly<Record<string, unknown>>>[] = options?.enableRowExpand
    ? [
        {
          id: '_actions',
          size: 56,
          header: () => <span className="sr-only">Preview or open</span>,
          meta: {
            stopRowClick: true,
            headerClassName: 'w-14 text-right',
            cellClassName: 'w-14 text-right',
          },
          cell: ({ row }) => {
            const expanded = row.getIsExpanded();
            return (
              <div className="inline-flex items-center justify-end gap-1">
                <button
                  type="button"
                  aria-label={expanded ? 'Collapse record preview' : 'Expand record preview'}
                  aria-expanded={expanded}
                  onClick={() => row.toggleExpanded()}
                  className="inline-flex h-6 w-6 items-center justify-center rounded-md text-muted-foreground/70 transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  {expanded ? (
                    <ChevronDown aria-hidden="true" className="h-3.5 w-3.5" />
                  ) : (
                    <ChevronRight aria-hidden="true" className="h-3.5 w-3.5" />
                  )}
                </button>
              </div>
            );
          },
        },
      ]
    : [];

  return [...dataCols, ...actionCol];
}

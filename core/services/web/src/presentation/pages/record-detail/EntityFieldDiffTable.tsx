import { Badge, DataTable, FormSection } from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Columns3 } from 'lucide-react';
import React, { useMemo } from 'react';
import type { EntityFieldDiff, GemCrosswalkEntry } from '../../../domain';

export interface EntityFieldDiffTableProps {
  readonly gemEntries: readonly GemCrosswalkEntry[];
  readonly fieldDiffs: readonly EntityFieldDiff[];
}

function formatFieldLabel(fieldName: string): string {
  return fieldName.replaceAll('_', ' ').replace(/\b\w/g, (c) => c.toUpperCase());
}

export function EntityFieldDiffTable({
  gemEntries,
  fieldDiffs,
}: EntityFieldDiffTableProps): React.JSX.Element {
  const connectionColumns = useMemo(() => {
    const seen = new Set<string>();
    const list: Array<{ readonly connectionId: string; readonly label: string }> = [];
    for (const entry of gemEntries) {
      if (!seen.has(entry.connectionId)) {
        seen.add(entry.connectionId);
        list.push({ connectionId: entry.connectionId, label: entry.externalSystem });
      }
    }
    return list;
  }, [gemEntries]);

  const columns = useMemo<ColumnDef<EntityFieldDiff>[]>(
    () => [
      {
        accessorKey: 'fieldName',
        header: 'Canonical Field',
        cell: ({ row }) => (
          <div className="flex items-center gap-2">
            <span className="font-medium text-foreground">
              {formatFieldLabel(row.original.fieldName)}
            </span>
            {row.original.hasDrift ? (
              <Badge
                variant="outline"
                className="border-status-warning-border bg-status-warning-bg text-[0.6875rem] text-status-warning-fg"
              >
                Drift
              </Badge>
            ) : null}
          </div>
        ),
      },
      ...connectionColumns.map(
        (col): ColumnDef<EntityFieldDiff> => ({
          id: `conn_${col.connectionId}`,
          header: col.label,
          cell: ({ row }) => {
            const val = row.original.valuesByConnection[col.connectionId];
            return val ? (
              <span
                className={`font-mono text-xs ${
                  row.original.hasDrift ? 'font-semibold text-status-warning-fg' : 'text-foreground'
                }`}
              >
                {val}
              </span>
            ) : (
              <span className="text-xs text-muted-foreground">—</span>
            );
          },
        }),
      ),
    ],
    [connectionColumns],
  );

  const driftedCount = fieldDiffs.filter((d) => d.hasDrift).length;

  return (
    <FormSection
      title="Cross-App Field Comparison"
      description={
        driftedCount > 0
          ? `${driftedCount} field${driftedCount === 1 ? '' : 's'} currently differ across connected apps.`
          : 'All synced canonical fields match across connected apps.'
      }
    >
      <DataTable
        variant="grid"
        maxHeight="none"
        columns={columns}
        data={fieldDiffs}
        getRowId={(d) => d.fieldName}
        ariaLabel="Cross-app canonical field comparison"
        emptyIcon={<Columns3 aria-hidden="true" className="h-5 w-5" />}
        emptyTitle="No field comparison data available"
      />
    </FormSection>
  );
}

import {
  Button,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Pencil, Trash2 } from 'lucide-react';
import type { PolicyRecord } from '../../../domain';
import { getCategoryBadgeClass } from '../../shared';

export interface BuildPolicyColumnsOptions {
  readonly typeLabelMap: ReadonlyMap<string, string>;
  readonly canOperate: boolean;
  readonly canAdmin: boolean;
  readonly isDeletePending: boolean;
  readonly onEdit: (policy: PolicyRecord) => void;
  readonly onDelete: (policy: PolicyRecord) => void;
}

function humanizeToken(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) return '';
  if (/^[A-Z0-9_-]+$/.test(trimmed) || trimmed.includes('_')) {
    return trimmed
      .toLowerCase()
      .split(/[_\s]+/)
      .filter(Boolean)
      .map((part) => part.charAt(0).toUpperCase() + part.slice(1))
      .join(' ');
  }
  return trimmed;
}

function formatScopeSummary(scopeJson: Readonly<Record<string, unknown>>): string {
  const entries = Object.entries(scopeJson);
  if (entries.length === 0) return 'Global';
  return entries
    .map(([key, val]) => `${humanizeToken(key)}: ${humanizeToken(String(val))}`)
    .join(' · ');
}

export function buildPolicyColumns({
  typeLabelMap,
  canOperate,
  canAdmin,
  isDeletePending,
  onEdit,
  onDelete,
}: BuildPolicyColumnsOptions): ColumnDef<PolicyRecord>[] {
  const columns: ColumnDef<PolicyRecord>[] = [
    {
      accessorKey: 'name',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Policy" />,
      cell: ({ row }) => (
        <div className="min-w-0 max-w-md space-y-0.5">
          <div
            title={row.original.name}
            className="truncate text-sm font-semibold leading-snug text-brand-ink decoration-brand-ink/40 underline-offset-2 group-hover:underline"
          >
            {row.original.name}
          </div>
          {row.original.description ? (
            <p
              title={row.original.description}
              className="truncate text-xs text-muted-foreground"
            >
              {row.original.description}
            </p>
          ) : null}
        </div>
      ),
    },
    {
      accessorKey: 'policyType',
      header: ({ column }) => <DataTableColumnHeader column={column} title="Type" />,
      cell: ({ row }) => {
        const label = typeLabelMap.get(row.original.policyType) ?? row.original.policyType;
        return (
          <span
            className={`inline-flex items-center whitespace-nowrap rounded-md border px-2 py-0.5 text-xs font-medium ${getCategoryBadgeClass(row.original.policyType)}`}
          >
            {label}
          </span>
        );
      },
    },
    {
      id: 'scope',
      header: 'Scope',
      cell: ({ row }) => {
        const entries = Object.entries(row.original.scopeJson);
        if (entries.length === 0) {
          return <span className="whitespace-nowrap text-sm text-muted-foreground">Global</span>;
        }
        const summary = formatScopeSummary(row.original.scopeJson);
        return (
          <span
            title={summary}
            className="block max-w-56 truncate text-sm text-foreground/85"
          >
            {summary}
          </span>
        );
      },
    },
    {
      accessorKey: 'version',
      size: 84,
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Version" align="right" />
      ),
      meta: { headerClassName: 'w-20 text-right', cellClassName: 'w-20 text-right' },
      cell: ({ row }) => (
        <span className="whitespace-nowrap text-sm font-medium tabular-nums text-muted-foreground">
          v{row.original.version}
        </span>
      ),
    },
    {
      accessorKey: 'isActive',
      size: 120,
      header: ({ column }) => <DataTableColumnHeader column={column} title="Status" />,
      cell: ({ row }) => (
        <StatusBadge
          tone={row.original.isActive ? StatusTone.HEALTHY : StatusTone.NEUTRAL}
          label={row.original.isActive ? 'Active' : 'Inactive'}
        />
      ),
    },
    {
      accessorKey: 'updatedAtUtc',
      size: 140,
      header: ({ column }) => (
        <DataTableColumnHeader column={column} title="Updated" align="right" />
      ),
      meta: { headerClassName: 'w-36 text-right', cellClassName: 'w-36 text-right' },
      cell: ({ row }) => (
        <span
          title={`${formatLocalTimestamp(row.original.updatedAtUtc)} (${formatUtcTimestamp(row.original.updatedAtUtc)})`}
          className="whitespace-nowrap text-sm tabular-nums text-muted-foreground"
        >
          {formatRelativeTime(row.original.updatedAtUtc)}
        </span>
      ),
    },
  ];

  if (canOperate || canAdmin) {
    columns.push({
      id: 'actions',
      size: 80,
      header: () => <span className="sr-only">Actions</span>,
      enableSorting: false,
      meta: {
        stopRowClick: true,
        headerClassName: 'w-20 text-right',
        cellClassName: 'w-20 text-right whitespace-nowrap',
      },
      cell: ({ row }) => (
        <div className="inline-flex items-center justify-end gap-0.5">
          {canOperate ? (
            <Button
              type="button"
              size="icon-xs"
              variant="ghost"
              className="text-muted-foreground hover:text-foreground"
              aria-label={`Edit ${row.original.name}`}
              onClick={() => onEdit(row.original)}
            >
              <Pencil aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          ) : null}
          {canAdmin ? (
            <Button
              type="button"
              size="icon-xs"
              variant="ghost"
              className="text-muted-foreground hover:bg-destructive/10 hover:text-destructive"
              disabled={isDeletePending}
              aria-label={`Delete ${row.original.name}`}
              onClick={() => onDelete(row.original)}
            >
              <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
            </Button>
          ) : null}
        </div>
      ),
    });
  }

  return columns;
}

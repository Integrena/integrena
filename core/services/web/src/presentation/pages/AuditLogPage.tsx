import {
  Button,
  CopyableIdPill,
  DataTable,
  DataTableColumnHeader,
  formatLocalTimestamp,
  formatRelativeTime,
  formatUtcTimestamp,
  PageHeader,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef, PaginationState } from '@tanstack/react-table';
import { RefreshCw, ShieldCheck } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useAuditLog, useDebouncedValue, useOperatorSession } from '../../application';
import {
  type AuditLogItem,
  canViewAuditLog,
  OperatorAuditAction,
  PlatformCapability,
} from '../../domain';
import { AccessRestrictedCard, ApiProblemBanner, getCategoryBadgeClass } from '../shared';

const ALL_ACTIONS = '__ALL__';

export function AuditLogPage(): React.JSX.Element {
  const { capabilities, orgUnitId } = useOperatorSession();
  const canAudit = canViewAuditLog(capabilities);

  const [actionFilter, setActionFilter] = useState<string>(ALL_ACTIONS);
  const [actorSearch, setActorSearch] = useState<string>('');
  const [pagination, setPagination] = useState<PaginationState>({ pageIndex: 0, pageSize: 25 });

  const debouncedActor = useDebouncedValue(actorSearch.trim(), 300);

  const auditQuery = useAuditLog(
    {
      action: actionFilter === ALL_ACTIONS ? undefined : actionFilter,
      actorSubject: debouncedActor || undefined,
      limit: pagination.pageSize,
      offset: pagination.pageIndex * pagination.pageSize,
    },
    { enabled: canAudit },
  );

  const columns = useMemo<readonly ColumnDef<AuditLogItem, unknown>[]>(
    () => [
      {
        accessorKey: 'actorSubject',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Actor" />,
        cell: ({ row }) => (
          <div className="min-w-0 max-w-52 space-y-0.5">
            <div
              title={row.original.actorSubject}
              className="truncate text-sm font-semibold text-brand-ink"
            >
              {row.original.actorSubject}
            </div>
            <div title={row.original.id} className="truncate text-xs text-muted-foreground">
              {row.original.id}
            </div>
          </div>
        ),
      },
      {
        accessorKey: 'action',
        header: ({ column }) => <DataTableColumnHeader column={column} title="Action" />,
        cell: ({ row }) => {
          const action = row.original.action;
          const tone =
            action.includes('DELETE') || action.includes('TERMINATE')
              ? StatusTone.CRITICAL
              : action.includes('CANCEL') || action.includes('RESET') || action.includes('PAUSE')
                ? StatusTone.WARNING
                : StatusTone.REPLAY;
          return <StatusBadge label={action} tone={tone} />;
        },
      },
      {
        id: 'resource',
        header: 'Target Resource',
        cell: ({ row }) => (
          <div className="flex items-center gap-2 whitespace-nowrap">
            <span
              className={`inline-flex items-center whitespace-nowrap rounded-md border px-2 py-0.5 text-xs font-medium ${getCategoryBadgeClass(row.original.resourceType)}`}
            >
              {row.original.resourceType}
            </span>
            <CopyableIdPill value={row.original.resourceId} truncateLength={16} />
          </div>
        ),
      },
      {
        accessorKey: 'reason',
        header: 'Reason & Context',
        cell: ({ row }) => {
          const metaEntries = Object.entries(row.original.metadata);
          const metaSummary = metaEntries
            .slice(0, 3)
            .map(([k, v]) => `${k}: ${v}`)
            .join(' · ');
          return (
            <div className="min-w-0 max-w-md space-y-0.5">
              <p title={row.original.reason} className="truncate text-sm text-foreground">
                {row.original.reason}
              </p>
              {metaSummary ? (
                <p title={metaSummary} className="truncate text-xs text-muted-foreground">
                  {metaSummary}
                </p>
              ) : null}
            </div>
          );
        },
      },
      {
        accessorKey: 'createdAtUtc',
        size: 140,
        header: ({ column }) => (
          <DataTableColumnHeader column={column} title="Time" align="right" />
        ),
        meta: { headerClassName: 'w-36 text-right', cellClassName: 'w-36 text-right' },
        cell: ({ row }) => (
          <span
            title={`${formatLocalTimestamp(row.original.createdAtUtc)} (${formatUtcTimestamp(row.original.createdAtUtc)})`}
            className="whitespace-nowrap text-sm tabular-nums text-muted-foreground"
          >
            {formatRelativeTime(row.original.createdAtUtc)}
          </span>
        ),
      },
    ],
    [],
  );

  if (!canAudit) {
    return (
      <div className="space-y-6">
        <PageHeader title="Audit Log" />
        <AccessRestrictedCard requiredCapability={PlatformCapability.SECURITY_AUDITOR} />
      </div>
    );
  }

  return (
    <div className="space-y-6">
      <PageHeader
        title="Audit Log"
        description="Immutable trail of operator mutations, replays, policy updates, and administrative actions."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={auditQuery.isFetching}
            onClick={() => void auditQuery.refetch()}
            className="h-8 gap-1.5 text-xs"
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${auditQuery.isFetching ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <ApiProblemBanner
        problem={auditQuery.problem}
        onRetry={() => void auditQuery.refetch()}
        titlePrefix="Audit Log Query Failed"
      />

      <DataTable
        variant="grid"
        density="comfortable"
        enableRowSelection
        ariaLabel="Immutable operator audit log"
        data={auditQuery.data?.items ?? []}
        columns={columns}
        getRowId={(row) => row.id}
        isLoading={auditQuery.isLoading}
        manualPagination
        pagination={pagination}
        onPaginationChange={setPagination}
        totalRowCount={auditQuery.data?.totalCount ?? 0}
        filterResetKey={`${orgUnitId}|${actionFilter}|${debouncedActor}`}
        searchValue={actorSearch}
        onSearchChange={setActorSearch}
        searchPlaceholder="Filter by OIDC actor subject..."
        searchAriaLabel="Filter by actor subject"
        hasActiveFilters={actionFilter !== ALL_ACTIONS || actorSearch.trim().length > 0}
        onClearFilters={() => {
          setActionFilter(ALL_ACTIONS);
          setActorSearch('');
        }}
        filterSlot={
          <Select value={actionFilter} onValueChange={setActionFilter}>
            <SelectTrigger aria-label="Filter audit action" className="h-8 w-56 text-xs">
              <SelectValue placeholder="All Actions" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL_ACTIONS}>All Actions</SelectItem>
              {Object.values(OperatorAuditAction).map((action) => (
                <SelectItem key={action} value={action}>
                  {action}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        }
        emptyIcon={<ShieldCheck aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No operator audit records yet"
      />
    </div>
  );
}

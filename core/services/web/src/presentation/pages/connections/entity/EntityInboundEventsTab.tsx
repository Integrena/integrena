import {
  Button,
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
  Input,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Skeleton,
} from '@integrena/ui';
import { Radio, Search } from 'lucide-react';
import React, { useState } from 'react';
import { useEntityInboundEvents } from '../../../../application';
import { type ConnectionEntityConfig, RawEventStatus } from '../../../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  formatInteger,
  InboundEventAuditRow,
  OffsetPaginationBar,
} from '../../../shared';

const PAGE_SIZE = 25;
const ALL_STATUSES = '__ALL__';

const STATUS_OPTIONS = [
  { value: ALL_STATUSES, label: 'All statuses' },
  { value: RawEventStatus.NORMALIZED, label: 'Normalized' },
  { value: RawEventStatus.QUARANTINED, label: 'Quarantined' },
  { value: RawEventStatus.RECEIVED, label: 'Received (In-Flight)' },
  { value: RawEventStatus.FAILED, label: 'Failed' },
] as const;

export interface EntityInboundEventsTabProps {
  readonly connectionId: string;
  readonly entity: ConnectionEntityConfig;
  readonly onNavigate: CockpitNavigateFn;
}

export function EntityInboundEventsTab({
  connectionId,
  entity,
  onNavigate,
}: EntityInboundEventsTabProps): React.JSX.Element {
  const [statusFilter, setStatusFilter] = useState<string>(ALL_STATUSES);
  const [searchInput, setSearchInput] = useState<string>('');
  const [appliedQuery, setAppliedQuery] = useState<string>('');
  const [offset, setOffset] = useState<number>(0);
  const [expandedIds, setExpandedIds] = useState<Readonly<Record<string, boolean>>>({});

  const eventsQuery = useEntityInboundEvents({
    connectionId,
    entityId: entity.id,
    status: statusFilter === ALL_STATUSES ? undefined : statusFilter,
    query: appliedQuery.length > 0 ? appliedQuery : undefined,
    limit: PAGE_SIZE,
    offset,
  });

  const items = eventsQuery.data?.items ?? [];
  const totalCount = eventsQuery.data?.totalCount ?? 0;

  const toggleExpanded = (id: string): void => {
    setExpandedIds((prev) => ({ ...prev, [id]: !prev[id] }));
  };

  const handleSearchSubmit = (event: React.FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    setOffset(0);
    setAppliedQuery(searchInput.trim());
  };

  return (
    <Card>
      <CardHeader className="space-y-3 pb-4">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <CardTitle className="flex items-center gap-2 text-base">
              <Radio aria-hidden="true" className="h-4 w-4 text-emerald-600 dark:text-emerald-400" />
              <span>Continuous Webhook Stream ({formatInteger(totalCount)})</span>
            </CardTitle>
            <CardDescription className="mt-1">
              Every inbound webhook event pushed to {entity.sourceEntityName} is captured
              immutably before normalization and searchable by exact Trace ID.
            </CardDescription>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            <form onSubmit={handleSearchSubmit} className="flex items-center gap-1.5">
              <div className="relative">
                <Search
                  aria-hidden="true"
                  className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground"
                />
                <Input
                  value={searchInput}
                  onChange={(e) => setSearchInput(e.target.value)}
                  placeholder="Exact Trace ID (ig_trc_...)"
                  aria-label="Filter inbound events by Trace ID"
                  className="h-8 w-56 pl-8 font-mono text-xs"
                />
              </div>
              <Button type="submit" variant="outline" size="sm" className="h-8 text-xs">
                Search
              </Button>
              {appliedQuery ? (
                <Button
                  type="button"
                  variant="ghost"
                  size="sm"
                  className="h-8 text-xs"
                  onClick={() => {
                    setSearchInput('');
                    setAppliedQuery('');
                    setOffset(0);
                  }}
                >
                  Clear
                </Button>
              ) : null}
            </form>

            <Select
              value={statusFilter}
              onValueChange={(next) => {
                setStatusFilter(next);
                setOffset(0);
              }}
            >
              <SelectTrigger
                className="h-8 w-44 text-xs"
                aria-label="Filter inbound events by status"
              >
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {STATUS_OPTIONS.map((option) => (
                  <SelectItem key={option.value} value={option.value} className="text-xs">
                    {option.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        </div>
      </CardHeader>

      <CardContent className="space-y-3">
        <ApiProblemBanner
          problem={eventsQuery.problem}
          onRetry={() => void eventsQuery.refetch()}
        />

        {eventsQuery.isLoading ? (
          <div className="space-y-2">
            <Skeleton className="h-12 w-full rounded-lg" />
            <Skeleton className="h-12 w-full rounded-lg" />
            <Skeleton className="h-12 w-full rounded-lg" />
          </div>
        ) : items.length === 0 ? (
          <div className="flex flex-col items-center justify-center gap-1.5 rounded-lg border border-dashed border-border bg-muted/15 py-12 text-center">
            <Radio aria-hidden="true" className="h-6 w-6 text-muted-foreground/60" />
            <p className="text-sm font-medium text-foreground">No inbound webhook events found</p>
            <p className="text-xs text-muted-foreground">
              {appliedQuery || statusFilter !== ALL_STATUSES
                ? 'Try clearing your Trace ID or status filter.'
                : 'Inbound webhook events will stream in here automatically as external systems push updates.'}
            </p>
          </div>
        ) : (
          <div className="space-y-2.5">
            {items.map((ev) => (
              <InboundEventAuditRow
                key={ev.id}
                event={ev}
                variant="stream"
                isOpen={Boolean(expandedIds[ev.id])}
                onToggle={() => toggleExpanded(ev.id)}
                onOpenPipeline={(traceId) => onNavigate({ to: '/lineage', q: traceId })}
              />
            ))}
          </div>
        )}

        {totalCount > PAGE_SIZE ? (
          <div className="pt-2">
            <OffsetPaginationBar
              offset={offset}
              pageSize={PAGE_SIZE}
              itemCount={items.length}
              totalCount={totalCount}
              isFetching={eventsQuery.isFetching}
              onPrevious={() => setOffset((prev) => Math.max(0, prev - PAGE_SIZE))}
              onNext={() => setOffset((prev) => prev + PAGE_SIZE)}
            />
          </div>
        ) : null}
      </CardContent>
    </Card>
  );
}

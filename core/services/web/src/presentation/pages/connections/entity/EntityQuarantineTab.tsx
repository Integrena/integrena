import { Card, CardContent, Skeleton } from '@integrena/ui';
import { AlertTriangle } from 'lucide-react';
import React, { useState } from 'react';
import { useEntityInboundEvents } from '../../../../application';
import { type ConnectionEntityConfig, RawEventStatus } from '../../../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  OffsetPaginationBar,
  QuarantinedInboundEventsCard,
} from '../../../shared';

const PAGE_SIZE = 50;

export interface EntityQuarantineTabProps {
  readonly connectionId: string;
  readonly entity: ConnectionEntityConfig;
  readonly onNavigate: CockpitNavigateFn;
}

export function EntityQuarantineTab({
  connectionId,
  entity,
  onNavigate,
}: EntityQuarantineTabProps): React.JSX.Element {
  const [offset, setOffset] = useState(0);
  const query = useEntityInboundEvents({
    connectionId,
    entityId: entity.id,
    status: RawEventStatus.QUARANTINED,
    limit: PAGE_SIZE,
    offset,
  });

  if (query.isLoading) {
    return <Skeleton className="h-48 w-full rounded-lg" />;
  }

  const items = query.data?.items ?? [];
  const totalCount = query.data?.totalCount ?? 0;

  return (
    <div className="space-y-4">
      <ApiProblemBanner problem={query.problem} onRetry={() => void query.refetch()} />

      {items.length === 0 ? (
        <Card>
          <CardContent className="flex flex-col items-center justify-center gap-2 py-12 text-center">
            <AlertTriangle aria-hidden="true" className="h-6 w-6 text-muted-foreground/60" />
            <p className="text-sm font-medium text-foreground">
              No quarantined inbound events for {entity.sourceEntityName}
            </p>
            <p className="text-xs text-muted-foreground">
              Malformed webhook payloads isolated during stream validation appear here for
              inspection and replay.
            </p>
          </CardContent>
        </Card>
      ) : (
        <QuarantinedInboundEventsCard
          events={items}
          onOpenPipeline={(traceId) => onNavigate({ to: '/lineage', q: traceId })}
        />
      )}

      {totalCount > PAGE_SIZE ? (
        <OffsetPaginationBar
          offset={offset}
          pageSize={PAGE_SIZE}
          itemCount={items.length}
          totalCount={totalCount}
          isFetching={query.isFetching}
          onPrevious={() => setOffset((prev) => Math.max(0, prev - PAGE_SIZE))}
          onNext={() => setOffset((prev) => prev + PAGE_SIZE)}
        />
      ) : null}
    </div>
  );
}

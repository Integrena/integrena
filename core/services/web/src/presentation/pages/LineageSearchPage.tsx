import { Button, PageHeader, StatCard } from '@integrena/ui';
import { Database, GitBranch, Inbox, RefreshCw, Send } from 'lucide-react';
import React, { useEffect, useMemo, useState } from 'react';
import { useLineageSearch, useOperatorSession } from '../../application';
import { canOperateCockpit, isRawEventFailureStatus } from '../../domain';
import {
  type CockpitNavigateFn,
  formatInteger,
  type ReplaySeed,
  ReplaySheet,
} from '../shared';
import { LineageRecordsSection } from './lineage/LineageRecordsSection';
import { LineageDiagnosisBanner, LineageSearchControls } from './lineage/LineageSearchHeader';
import { LineageTraceSections } from './lineage/LineageTraceSections';
import { LineageWorkflowLinksSection } from './lineage/LineageWorkflowLinksSection';
import {
  buildLineageDeliveryColumns,
  buildLineageGemColumns,
  buildLineageRawEventColumns,
} from './lineage/lineage-columns';
import { buildReplayTreeNodes, buildTraceTimelineItems } from './lineage/lineage-view-helpers';

export interface LineageSearchPageProps {
  readonly initialQuery?: string;
  readonly onQueryChange?: (nextQuery: string) => void;
  readonly onNavigate?: CockpitNavigateFn;
}

export function LineageSearchPage({
  initialQuery = '',
  onQueryChange,
  onNavigate,
}: LineageSearchPageProps): React.JSX.Element {
  const { capabilities } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);

  const [inputValue, setInputValue] = useState(initialQuery);
  const [submittedQuery, setSubmittedQuery] = useState(initialQuery);
  const [replaySeed, setReplaySeed] = useState<ReplaySeed | null>(null);

  useEffect(() => {
    setInputValue(initialQuery);
    setSubmittedQuery(initialQuery);
  }, [initialQuery]);

  const lineageQuery = useLineageSearch(submittedQuery);
  const result = lineageQuery.data;

  const handleSubmit = (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const clean = inputValue.trim();
    setSubmittedQuery(clean);
    onQueryChange?.(clean);
  };

  const verifiedCorrelationId = useMemo(
    () =>
      result?.traces.find((t) => t.correlationId)?.correlationId ??
      result?.rawEvents.find((ev) => ev.correlationId)?.correlationId ??
      null,
    [result],
  );
  const primaryTraceId = result?.traces[0]?.traceId ?? result?.rawEvents[0]?.traceId ?? null;
  const traceTimelineItems = useMemo(() => buildTraceTimelineItems(result), [result]);
  const replayTreeNodes = useMemo(() => buildReplayTreeNodes(result), [result]);

  const rawEventColumns = useMemo(
    () =>
      buildLineageRawEventColumns({
        canOperate,
        verifiedCorrelationId,
        primaryTraceId,
        onReplaySeed: setReplaySeed,
      }),
    [canOperate, primaryTraceId, verifiedCorrelationId],
  );

  const gemColumns = useMemo(() => buildLineageGemColumns(), []);

  const deliveryColumns = useMemo(
    () =>
      buildLineageDeliveryColumns({
        canOperate,
        verifiedCorrelationId,
        primaryTraceId,
        onReplaySeed: setReplaySeed,
      }),
    [canOperate, primaryTraceId, verifiedCorrelationId],
  );

  const quarantinedRawCount =
    result?.rawEvents.filter((ev) => isRawEventFailureStatus(ev.status)).length ?? 0;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Lineage"
        actions={
          submittedQuery.trim().length > 0 ? (
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={lineageQuery.isFetching}
              onClick={() => void lineageQuery.refetch()}
              className="gap-1.5"
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${lineageQuery.isFetching ? 'animate-spin' : ''}`}
              />
              <span>Refresh</span>
            </Button>
          ) : undefined
        }
      />

      <LineageSearchControls
        inputValue={inputValue}
        submittedQuery={submittedQuery}
        isLoading={lineageQuery.isLoading}
        problem={lineageQuery.problem}
        onInputChange={setInputValue}
        onSubmit={handleSubmit}
        onRetry={() => void lineageQuery.refetch()}
      />

      {result ? (
        <div className="space-y-6">
          <LineageDiagnosisBanner diagnosis={result.diagnosis} />

          <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
            <StatCard
              title="Matched Records"
              value={formatInteger(result.matchedRecords.length)}
              icon={<Database aria-hidden="true" />}
            />
            <StatCard
              title="Inbound Events"
              value={formatInteger(result.rawEvents.length)}
              tone={quarantinedRawCount > 0 ? 'warning' : 'healthy'}
              icon={<Inbox aria-hidden="true" />}
            />
            <StatCard
              title="Outbound Deliveries"
              value={formatInteger(result.deliveries.length)}
              icon={<Send aria-hidden="true" />}
            />
            <StatCard
              title="Trace Events"
              value={formatInteger(result.traces.length)}
              icon={<GitBranch aria-hidden="true" />}
            />
          </div>

          <LineageRecordsSection result={result} onNavigate={onNavigate} />

          <LineageWorkflowLinksSection
            links={result.workflowLinks ?? []}
            onNavigate={onNavigate}
          />

          <LineageTraceSections
            result={result}
            submittedQuery={submittedQuery}
            primaryTraceId={primaryTraceId}
            rawEventColumns={rawEventColumns}
            gemColumns={gemColumns}
            deliveryColumns={deliveryColumns}
            replayTreeNodes={replayTreeNodes}
            traceTimelineItems={traceTimelineItems}
            onSelectTrace={(traceId) => {
              setInputValue(traceId);
              setSubmittedQuery(traceId);
              onQueryChange?.(traceId);
            }}
          />
        </div>
      ) : null}

      <ReplaySheet seed={replaySeed} onClose={() => setReplaySeed(null)} />
    </div>
  );
}

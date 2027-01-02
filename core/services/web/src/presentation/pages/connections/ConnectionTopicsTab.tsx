import {
  Badge,
  Button,
  DataTable,
  FormSection,
  formatLocalTimestamp,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { Eye, Loader2, Radio, RefreshCw } from 'lucide-react';
import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { useInspectConnectionTopics } from '../../../application';
import type {
  ConnectionSpec,
  InspectedMessageSample,
  InspectedTopic,
} from '../../../domain';
import { ApiProblemBanner } from '../../shared';

export interface ConnectionTopicsTabProps {
  readonly conn: ConnectionSpec;
  readonly canOperate: boolean;
}

export function ConnectionTopicsTab({
  conn,
  canOperate,
}: ConnectionTopicsTabProps): React.JSX.Element {
  const inspectMutation = useInspectConnectionTopics();
  const { mutateAsync: inspectTopicsAsync, reset: resetInspect, isPending: isInspectPending } =
    inspectMutation;
  const [topics, setTopics] = useState<readonly InspectedTopic[]>([]);
  const [samples, setSamples] = useState<readonly InspectedMessageSample[]>([]);
  const [peekedTopic, setPeekedTopic] = useState<string | null>(null);
  const [hasLoaded, setHasLoaded] = useState(false);

  useEffect(() => {
    resetInspect();
    setTopics([]);
    setSamples([]);
    setPeekedTopic(null);
    setHasLoaded(false);
  }, [conn.id, resetInspect]);

  const handleBrowseTopics = useCallback(async (): Promise<void> => {
    resetInspect();
    const res = await inspectTopicsAsync({ connectionId: conn.id, peekLimit: 0 });
    if (res.ok) {
      setTopics(res.value.topics);
      setHasLoaded(true);
    }
  }, [conn.id, inspectTopicsAsync, resetInspect]);

  const handlePeekTopic = useCallback(
    async (topicName: string): Promise<void> => {
      resetInspect();
      setPeekedTopic(topicName);
      const res = await inspectTopicsAsync({
        connectionId: conn.id,
        peekTopic: topicName,
        peekLimit: 5,
      });
      if (res.ok) {
        setTopics(res.value.topics);
        setSamples(res.value.samples);
        setHasLoaded(true);
      }
    },
    [conn.id, inspectTopicsAsync, resetInspect],
  );

  const columns = useMemo<ColumnDef<InspectedTopic>[]>(
    () => [
      {
        accessorKey: 'topic',
        header: 'Topic Name',
        cell: ({ row }) => (
          <code className="font-mono text-xs font-medium text-foreground">
            {row.original.topic}
          </code>
        ),
      },
      {
        accessorKey: 'partitionCount',
        header: 'Partitions',
        cell: ({ row }) => (
          <span className="font-mono text-xs tabular-nums text-muted-foreground">
            {row.original.partitionCount}
          </span>
        ),
      },
      {
        id: 'actions',
        header: 'Inspect',
        cell: ({ row }) =>
          canOperate ? (
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isInspectPending}
              onClick={() => void handlePeekTopic(row.original.topic)}
              className="gap-1.5"
            >
              <Eye aria-hidden="true" className="h-3.5 w-3.5" />
              <span>Peek 5 Samples</span>
            </Button>
          ) : null,
      },
    ],
    [canOperate, handlePeekTopic, isInspectPending],
  );

  const problem =
    inspectMutation.data && !inspectMutation.data.ok ? inspectMutation.data.error : null;

  return (
    <div className="space-y-5">
      <FormSection
        title="Broker Topics"
        description="Browse live topics from this broker and peek up to 5 PII-scrubbed sample messages (read-only, audited)."
        actions={
          canOperate ? (
            <Button
              type="button"
              size="sm"
              variant="outline"
              disabled={inspectMutation.isPending}
              onClick={() => void handleBrowseTopics()}
              className="gap-1.5"
            >
              {inspectMutation.isPending ? (
                <Loader2 aria-hidden="true" className="h-3.5 w-3.5 animate-spin" />
              ) : (
                <RefreshCw aria-hidden="true" className="h-3.5 w-3.5" />
              )}
              <span>{hasLoaded ? 'Refresh Topics' : 'Browse Topics'}</span>
            </Button>
          ) : undefined
        }
      >
        <div className="space-y-4">
          <ApiProblemBanner problem={problem} onRetry={() => void handleBrowseTopics()} />
          <DataTable
            variant="grid"
            density="comfortable"
            columns={columns}
            data={[...topics]}
            getRowId={(row) => row.topic}
            ariaLabel="Broker topics table"
            emptyIcon={<Radio aria-hidden="true" className="h-6 w-6" />}
            emptyTitle={
              hasLoaded
                ? 'No application topics found on this broker'
                : 'Click Browse Topics to inspect live broker metadata'
            }
          />
        </div>
      </FormSection>

      {peekedTopic ? (
        <FormSection
          title={`Sample Messages: ${peekedTopic}`}
          description="Read-only bounded previews (max 4 KiB per message, secrets scrubbed before display)."
          actions={
            <StatusBadge
              tone={samples.length > 0 ? StatusTone.HEALTHY : StatusTone.NEUTRAL}
              label={`${samples.length} sample${samples.length === 1 ? '' : 's'}`}
            />
          }
        >
          {samples.length === 0 ? (
            <p className="text-sm text-muted-foreground">
              No messages available on topic <code className="font-mono">{peekedTopic}</code>.
            </p>
          ) : (
            <div className="space-y-3">
              {samples.map((s) => (
                <div
                  key={`${s.topic}:${s.partition}:${s.offset}`}
                  className="space-y-1.5 rounded-md border border-border bg-muted/25 p-3"
                >
                  <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                    <Badge variant="outline">P{s.partition}</Badge>
                    <span className="font-mono tabular-nums">offset {s.offset}</span>
                    {s.key ? (
                      <span className="font-mono text-foreground">key={s.key}</span>
                    ) : null}
                    {s.timestampUtc ? (
                      <span>{formatLocalTimestamp(s.timestampUtc)}</span>
                    ) : null}
                    {s.truncated ? <Badge variant="secondary">Truncated</Badge> : null}
                  </div>
                  <pre className="max-h-40 overflow-auto rounded bg-background p-2 font-mono text-xs text-foreground">
                    {s.payloadPreview || '(empty payload)'}
                  </pre>
                </div>
              ))}
            </div>
          )}
        </FormSection>
      ) : null}
    </div>
  );
}

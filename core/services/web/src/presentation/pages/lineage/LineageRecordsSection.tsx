import { Badge, Button, CopyableIdPill, FormSection } from '@integrena/ui';
import { ArrowUpRight, Link2, ShieldAlert } from 'lucide-react';
import React from 'react';
import type { LineageSearchResult } from '../../../domain';
import {
  type CockpitNavigateFn,
  formatRecordValueNode,
  ReadOnlyFieldGrid,
} from '../../shared';

export interface LineageRecordsSectionProps {
  readonly result: LineageSearchResult;
  readonly onNavigate?: CockpitNavigateFn;
}

const MAX_FIELDS_PREVIEW = 6;

export function LineageRecordsSection({
  result,
  onNavigate,
}: LineageRecordsSectionProps): React.JSX.Element {
  return (
    <>
      {result.matchedRecords.length > 0 ? (
        <FormSection
          title={`Matched Records (${result.matchedRecords.length})`}
          actions={
            result.piiMasked ? (
              <Badge variant="outline" className="gap-1 text-xs">
                <ShieldAlert aria-hidden="true" className="h-3 w-3" />
                <span>PII Masked</span>
              </Badge>
            ) : undefined
          }
        >
          <div className="space-y-4">
            {result.matchedRecords.map((rec) => {
              const allEntries = Object.entries(rec.data);
              const entries = allEntries.slice(0, MAX_FIELDS_PREVIEW);
              const hiddenCount = Math.max(0, allEntries.length - MAX_FIELDS_PREVIEW);
              return (
                <div
                  key={`${rec.entityKey}:${rec.recordId}`}
                  className="space-y-3 rounded-lg border border-border bg-muted/20 p-3.5"
                >
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <div className="flex flex-wrap items-center gap-2">
                      <Badge variant="secondary" className="text-xs">
                        {rec.label}
                      </Badge>
                      <CopyableIdPill value={rec.displayKey} />
                      {rec.recordId !== rec.displayKey ? (
                        <CopyableIdPill value={rec.recordId} prefixLabel="ID" truncateLength={20} />
                      ) : null}
                    </div>
                    {onNavigate ? (
                      <Button
                        type="button"
                        variant="ghost"
                        size="xs"
                        onClick={() =>
                          onNavigate({
                            to: '/explorer/$entityKey/$recordId',
                            entityKey: rec.entityKey,
                            recordId: rec.recordId,
                          })
                        }
                        className="gap-1"
                      >
                        <span>Open Record</span>
                        <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
                      </Button>
                    ) : null}
                  </div>
                  <ReadOnlyFieldGrid
                    items={entries.map(([key, value]) => ({
                      key,
                      label: key.replace(/_/g, ' '),
                      value: formatRecordValueNode(value),
                    }))}
                  />
                  {hiddenCount > 0 ? (
                    <p className="text-xs text-muted-foreground">
                      +{hiddenCount} more {hiddenCount === 1 ? 'field' : 'fields'} available in
                      record details.
                    </p>
                  ) : null}
                </div>
              );
            })}
          </div>
        </FormSection>
      ) : null}

      {result.relatedRecords.length > 0 ? (
        <FormSection title={`Related Records (${result.relatedRecords.length})`}>
          <div className="flex flex-wrap items-center gap-2.5 text-xs">
            {result.relatedRecords.map((rel) => (
              <div
                key={`${rel.entityKey}:${rel.recordId}`}
                className="flex items-center gap-2 rounded-lg border border-border bg-muted/30 px-3 py-1.5"
              >
                <Link2 aria-hidden="true" className="h-3.5 w-3.5 text-muted-foreground" />
                <span className="text-muted-foreground">{rel.relationshipLabel}:</span>
                <CopyableIdPill value={rel.displayKey} />
                <Badge variant="outline" className="text-[10px]">
                  {rel.direction}
                </Badge>
                {onNavigate ? (
                  <Button
                    type="button"
                    variant="ghost"
                    size="icon-xs"
                    aria-label={`Open ${rel.label} ${rel.displayKey}`}
                    onClick={() =>
                      onNavigate({
                        to: '/explorer/$entityKey/$recordId',
                        entityKey: rel.entityKey,
                        recordId: rel.recordId,
                      })
                    }
                  >
                    <ArrowUpRight aria-hidden="true" className="h-3 w-3" />
                  </Button>
                ) : null}
              </div>
            ))}
          </div>
        </FormSection>
      ) : null}
    </>
  );
}

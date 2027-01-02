import { DataTable, FormSection, Skeleton } from '@integrena/ui';
import { Link2 } from 'lucide-react';
import React, { useMemo } from 'react';
import { useEntityGroupDetail } from '../../../application';
import type { DataEntityRecordDetail, GemCrosswalkEntry } from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, ReadOnlyFieldGrid } from '../../shared';
import { EntityCrossAppCard } from './EntityCrossAppCard';
import { EntityFieldDiffTable } from './EntityFieldDiffTable';
import {
  buildGemColumns,
  buildLinkedContextItems,
  buildRecordFieldItems,
} from './record-detail-helpers';

export interface RecordDataTabProps {
  readonly detail: DataEntityRecordDetail;
  readonly canReplay?: boolean;
  readonly onReplayGemEntry?: (entry: GemCrosswalkEntry) => void;
  readonly onNavigate: CockpitNavigateFn;
}

export function RecordDataTab({
  detail,
  canReplay = false,
  onReplayGemEntry,
  onNavigate,
}: RecordDataTabProps): React.JSX.Element {
  const recordFieldItems = useMemo(() => buildRecordFieldItems(detail), [detail]);
  const linkedContextItems = useMemo(
    () => buildLinkedContextItems(detail, onNavigate),
    [detail, onNavigate],
  );
  const gemColumns = useMemo(() => buildGemColumns(), []);
  const rawGroupId = detail.data['group_id'];
  const groupId = typeof rawGroupId === 'string' ? rawGroupId.trim() : '';
  const groupEntityType = detail.lineage.gemEntries[0]?.entityType;
  const groupDetailQuery = useEntityGroupDetail(groupId, groupEntityType);
  const groupDetail = groupDetailQuery.data ?? null;
  const isGroupMissing = groupDetailQuery.problem?.status === 404;

  return (
    <>
      <FormSection title="Record Fields">
        {recordFieldItems.length > 0 ? (
          <ReadOnlyFieldGrid items={recordFieldItems} />
        ) : (
          <p className="text-xs text-muted-foreground">No fields available.</p>
        )}
      </FormSection>

      {linkedContextItems.length > 0 ? (
        <FormSection title="Linked Domain Context">
          <ReadOnlyFieldGrid items={linkedContextItems} />
        </FormSection>
      ) : null}

      {groupId && groupDetailQuery.isLoading ? (
        <FormSection title="Cross-App Identity Map">
          <Skeleton className="h-32 w-full rounded-lg" />
        </FormSection>
      ) : groupId && groupDetailQuery.problem && !isGroupMissing ? (
        <ApiProblemBanner
          problem={groupDetailQuery.problem}
          onRetry={() => void groupDetailQuery.refetch()}
        />
      ) : groupDetail && groupDetail.gemEntries.length > 0 ? (
        <>
          <EntityCrossAppCard
            group={groupDetail}
            canReplay={canReplay}
            onReplayEntry={onReplayGemEntry}
            onNavigate={onNavigate}
          />
          {groupDetail.fieldDiffs.length > 0 ? (
            <EntityFieldDiffTable
              gemEntries={groupDetail.gemEntries}
              fieldDiffs={groupDetail.fieldDiffs}
            />
          ) : null}
        </>
      ) : detail.lineage.gemEntries.length > 0 ? (
        <FormSection title={`Identity Crosswalk (${detail.lineage.gemEntries.length})`}>
          <DataTable
            variant="grid"
            maxHeight="none"
            columns={gemColumns}
            data={detail.lineage.gemEntries}
            getRowId={(g) => `${g.externalSystem}:${g.externalId}`}
            ariaLabel="Identity crosswalk entries"
            emptyIcon={<Link2 aria-hidden="true" className="h-5 w-5" />}
            emptyTitle="No crosswalk entries"
          />
        </FormSection>
      ) : null}
    </>
  );
}

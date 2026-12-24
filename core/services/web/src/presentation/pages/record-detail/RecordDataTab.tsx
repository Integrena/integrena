import { DataTable, FormSection } from '@integrena/ui';
import { Link2 } from 'lucide-react';
import React, { useMemo } from 'react';
import type { DataEntityCatalogItem, DataEntityRecordDetail } from '../../../domain';
import { type CockpitNavigateFn, ReadOnlyFieldGrid } from '../../shared';
import {
  buildCimContextItems,
  buildGemColumns,
  buildRecordFieldItems,
} from './record-detail-helpers';

export interface RecordDataTabProps {
  readonly detail: DataEntityRecordDetail;
  readonly entities?: readonly DataEntityCatalogItem[];
  readonly onNavigate: CockpitNavigateFn;
}

export function RecordDataTab({
  detail,
  entities,
  onNavigate,
}: RecordDataTabProps): React.JSX.Element {
  const recordFieldItems = useMemo(() => buildRecordFieldItems(detail), [detail]);
  const cimContextItems = useMemo(
    () => buildCimContextItems(detail, onNavigate, entities),
    [detail, onNavigate, entities],
  );
  const gemColumns = useMemo(() => buildGemColumns(), []);

  return (
    <>
      <FormSection title="Record Fields">
        {recordFieldItems.length > 0 ? (
          <ReadOnlyFieldGrid items={recordFieldItems} />
        ) : (
          <p className="text-xs text-muted-foreground">No fields available.</p>
        )}
      </FormSection>

      {cimContextItems.length > 0 ? (
        <FormSection title="Linked Domain Context">
          <ReadOnlyFieldGrid items={cimContextItems} />
        </FormSection>
      ) : null}

      {detail.lineage.gemEntries.length > 0 ? (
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

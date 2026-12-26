import { DataTable, FormSection } from '@integrena/ui';
import { Database } from 'lucide-react';
import React, { useMemo } from 'react';
import type { WorkflowBatchRecord } from '../../../domain';
import type { CockpitNavigateFn } from '../../shared';
import { buildWorkflowRecordColumns } from './workflow-record-columns';

export interface WorkflowRecordsTabProps {
  readonly records: readonly WorkflowBatchRecord[];
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowRecordsTab({
  records,
  onNavigate,
}: WorkflowRecordsTabProps): React.JSX.Element {
  const columns = useMemo(() => buildWorkflowRecordColumns(onNavigate), [onNavigate]);

  return (
    <FormSection title={`Batch Records (${records.length})`}>
      <DataTable
        variant="grid"
        maxHeight="none"
        ariaLabel="Workflow batch records"
        columns={columns}
        data={records}
        getRowId={(r) => `${r.entityKey}:${r.recordId}`}
        onRowClick={(r) =>
          onNavigate({
            to: '/explorer/$entityKey/$recordId',
            entityKey: r.entityKey,
            recordId: r.recordId,
          })
        }
        emptyIcon={<Database aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No individual records linked to this workflow run"
      />
    </FormSection>
  );
}

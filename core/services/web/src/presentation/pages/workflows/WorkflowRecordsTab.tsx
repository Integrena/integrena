import { DataTable, FormSection } from '@integrena/ui';
import { Database } from 'lucide-react';
import React, { useMemo } from 'react';
import type { WorkflowBatchRecord } from '../../../domain';
import { formatInteger } from '../../shared';
import { buildWorkflowRecordColumns } from './workflow-record-columns';

export interface WorkflowRecordsTabProps {
  readonly records: readonly WorkflowBatchRecord[];
  readonly totalCount?: number;
  readonly onSelectRecord: (record: WorkflowBatchRecord) => void;
}

export function WorkflowRecordsTab({
  records,
  totalCount,
  onSelectRecord,
}: WorkflowRecordsTabProps): React.JSX.Element {
  const columns = useMemo(() => buildWorkflowRecordColumns(onSelectRecord), [onSelectRecord]);
  const effectiveTotal = Math.max(totalCount ?? records.length, records.length);
  const isTruncated = effectiveTotal > records.length;

  return (
    <FormSection
      title={`Run Data (${formatInteger(effectiveTotal)})`}
      description={
        isTruncated
          ? `Showing the most recent ${formatInteger(records.length)} of ${formatInteger(effectiveTotal)} canonical records linked to this run.`
          : 'Canonical records processed during this workflow execution.'
      }
    >
      <DataTable
        variant="grid"
        maxHeight="none"
        ariaLabel="Workflow run records"
        columns={columns}
        data={records}
        getRowId={(r) => `${r.entityKey}:${r.recordId}`}
        onRowClick={(r) => onSelectRecord(r)}
        emptyIcon={<Database aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No individual records linked to this workflow run"
      />
    </FormSection>
  );
}

import { DataTable, FormSection } from '@integrena/ui';
import { Database } from 'lucide-react';
import React, { useMemo } from 'react';
import {
  PipelineStageOutcomeKind,
  type WorkflowBatchRecord,
  type WorkflowRunPipelineSummary,
} from '../../../domain';
import { formatInteger } from '../../shared';
import { buildWorkflowRecordColumns } from './workflow-record-columns';

export interface WorkflowRecordsTabProps {
  readonly records: readonly WorkflowBatchRecord[];
  readonly totalCount?: number;
  readonly pipelineSummary?: WorkflowRunPipelineSummary | null;
  readonly onSelectRecord: (record: WorkflowBatchRecord) => void;
}

function resolveEmptyDataTitle(summary: WorkflowRunPipelineSummary | null | undefined): string {
  if (!summary) {
    return 'No records processed in this run';
  }
  const hasNoNew = summary.stages.some(
    (s) =>
      s.outcome === PipelineStageOutcomeKind.NO_NEW_DATA ||
      s.outcome === PipelineStageOutcomeKind.UNCHANGED_SKIPPED,
  );
  if (hasNoNew) {
    return summary.headline || 'No new data fetched in this run';
  }
  return summary.headline || 'No individual records linked to this run';
}

export function WorkflowRecordsTab({
  records,
  totalCount,
  pipelineSummary,
  onSelectRecord,
}: WorkflowRecordsTabProps): React.JSX.Element {
  const columns = useMemo(() => buildWorkflowRecordColumns(onSelectRecord), [onSelectRecord]);
  const effectiveTotal = Math.max(totalCount ?? records.length, records.length);
  const isTruncated = effectiveTotal > records.length;

  return (
    <FormSection
      title={`Synced Records (${formatInteger(effectiveTotal)})`}
      description={
        isTruncated
          ? `Showing the most recent ${formatInteger(records.length)} of ${formatInteger(effectiveTotal)} canonical records created or updated in this run.`
          : 'Canonical records created or updated during this run.'
      }
    >
      <DataTable
        variant="grid"
        maxHeight="none"
        ariaLabel="Workflow run items"
        columns={columns}
        data={records}
        getRowId={(r) => `${r.entityKey}:${r.recordId}`}
        onRowClick={(r) => onSelectRecord(r)}
        emptyIcon={<Database aria-hidden="true" className="h-6 w-6" />}
        emptyTitle={resolveEmptyDataTitle(pipelineSummary)}
      />
    </FormSection>
  );
}

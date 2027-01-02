import {
  Button,
  DataTable,
  FormSection,
  Input,
  Label,
  StatusBadge,
  StatusTone,
} from '@integrena/ui';
import type { ColumnDef } from '@tanstack/react-table';
import { FolderSearch, Loader2 } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import { useInspectConnectionPaths } from '../../../application';
import type {
  ConnectionSpec,
  InspectedPathEntry,
  PathInspectionResult,
} from '../../../domain';
import { ApiProblemBanner } from '../../shared';

export interface ConnectionPathsTabProps {
  readonly conn: ConnectionSpec;
  readonly canOperate: boolean;
}

export function ConnectionPathsTab({
  conn,
  canOperate,
}: ConnectionPathsTabProps): React.JSX.Element {
  const inspectMutation = useInspectConnectionPaths();
  const [directory, setDirectory] = useState('');
  const [globPattern, setGlobPattern] = useState('*.xml');
  const [result, setResult] = useState<PathInspectionResult | null>(null);

  const handleInspect = async (e: React.FormEvent<HTMLFormElement>): Promise<void> => {
    e.preventDefault();
    inspectMutation.reset();
    const res = await inspectMutation.mutateAsync({
      connectionId: conn.id,
      directory: directory.trim(),
      globPattern: globPattern.trim() || '*',
    });
    if (res.ok) {
      setResult(res.value);
    }
  };

  const columns = useMemo<ColumnDef<InspectedPathEntry>[]>(
    () => [
      {
        accessorKey: 'name',
        header: 'Filename',
        cell: ({ row }) => (
          <code className="font-mono text-xs font-medium text-foreground">
            {row.original.name}
          </code>
        ),
      },
      {
        accessorKey: 'path',
        header: 'Full Path',
        cell: ({ row }) => (
          <span className="font-mono text-xs text-muted-foreground">{row.original.path}</span>
        ),
      },
      {
        accessorKey: 'matchesGlob',
        header: 'Glob Match',
        cell: ({ row }) => (
          <StatusBadge
            tone={row.original.matchesGlob ? StatusTone.HEALTHY : StatusTone.NEUTRAL}
            label={row.original.matchesGlob ? 'Matched' : 'Excluded'}
          />
        ),
      },
    ],
    [],
  );

  const problem =
    inspectMutation.data && !inspectMutation.data.ok ? inspectMutation.data.error : null;

  return (
    <FormSection
      title="File Drop Path & Glob Inspector"
      description="Preview matching batch drop files safely inside this connection's configured storage prefix."
      actions={
        result ? (
          <StatusBadge
            tone={result.matchedCount > 0 ? StatusTone.HEALTHY : StatusTone.NEUTRAL}
            label={`${result.matchedCount} matched of ${result.entries.length}`}
          />
        ) : undefined
      }
    >
      <div className="space-y-4">
        <form onSubmit={(e) => void handleInspect(e)} className="grid gap-3 sm:grid-cols-3">
          <div className="space-y-1.5">
            <Label htmlFor="drop-directory-input">Directory Prefix</Label>
            <Input
              id="drop-directory-input"
              aria-label="Directory Prefix"
              value={directory}
              onChange={(e) => setDirectory(e.target.value)}
              placeholder="inbound/drops"
              disabled={!canOperate || inspectMutation.isPending}
            />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="drop-glob-input">Filename Pattern (Glob)</Label>
            <Input
              id="drop-glob-input"
              aria-label="Filename Pattern"
              value={globPattern}
              onChange={(e) => setGlobPattern(e.target.value)}
              placeholder="*.xml"
              disabled={!canOperate || inspectMutation.isPending}
            />
          </div>
          <div className="flex items-end">
            {canOperate ? (
              <Button
                type="submit"
                size="sm"
                disabled={inspectMutation.isPending}
                className="w-full gap-1.5 sm:w-auto"
              >
                {inspectMutation.isPending ? (
                  <Loader2 aria-hidden="true" className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <FolderSearch aria-hidden="true" className="h-3.5 w-3.5" />
                )}
                <span>Preview Matching Files</span>
              </Button>
            ) : null}
          </div>
        </form>

        <ApiProblemBanner problem={problem} />

        <DataTable
          variant="grid"
          density="comfortable"
          columns={columns}
          data={[...(result?.entries ?? [])]}
          getRowId={(row) => row.path}
          ariaLabel="Drop-zone path inspection table"
          emptyIcon={<FolderSearch aria-hidden="true" className="h-6 w-6" />}
          emptyTitle={
            result
              ? `No files found under "${result.directory}"`
              : 'Enter a directory prefix and glob pattern, then click Preview Matching Files'
          }
        />
      </div>
    </FormSection>
  );
}

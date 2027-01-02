import { Button, TabsList, TabsTrigger } from '@integrena/ui';
import { ArrowUpRight, Database, Settings2, Table2 } from 'lucide-react';
import React from 'react';
import { type CockpitNavigateFn, formatInteger } from '../../../shared';

export interface EntityDetailTabBarProps {
  readonly entityTotalCount: number;
  readonly schemaFieldCount: number;
  readonly onNavigate: CockpitNavigateFn;
}

export function EntityDetailTabBar({
  entityTotalCount,
  schemaFieldCount,
  onNavigate,
}: EntityDetailTabBarProps): React.JSX.Element {
  return (
    <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border">
      <TabsList variant="underline" className="border-b-0">
        <TabsTrigger value="data" variant="underline" className="gap-1.5">
          <Database aria-hidden="true" className="h-4 w-4" />
          <span>Data ({formatInteger(entityTotalCount)})</span>
        </TabsTrigger>
        <TabsTrigger value="schema" variant="underline" className="gap-1.5">
          <Table2 aria-hidden="true" className="h-4 w-4" />
          <span>Schema ({schemaFieldCount})</span>
        </TabsTrigger>
        <TabsTrigger value="settings" variant="underline" className="gap-1.5">
          <Settings2 aria-hidden="true" className="h-4 w-4" />
          <span>Settings &amp; Watermark</span>
        </TabsTrigger>
      </TabsList>
      <Button
        type="button"
        variant="ghost"
        size="sm"
        className="mb-1 gap-1.5 text-xs text-muted-foreground hover:text-foreground"
        onClick={() => onNavigate({ to: '/workflows' })}
      >
        <span>View Runs &amp; Streams in Workflows</span>
        <ArrowUpRight aria-hidden="true" className="h-3.5 w-3.5" />
      </Button>
    </div>
  );
}

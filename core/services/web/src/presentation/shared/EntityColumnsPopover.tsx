import { Button, Checkbox, Popover, PopoverContent, PopoverTrigger } from '@integrena/ui';
import { Columns3, RotateCcw } from 'lucide-react';
import React from 'react';
import type { DataEntityColumn } from '../../domain';

export interface EntityColumnsPopoverProps {
  readonly columns: readonly DataEntityColumn[];
  readonly visibleKeys: ReadonlySet<string>;
  readonly onToggleColumn: (key: string) => void;
  readonly onResetDefaults: () => void;
}

export function EntityColumnsPopover({
  columns,
  visibleKeys,
  onToggleColumn,
  onResetDefaults,
}: EntityColumnsPopoverProps): React.JSX.Element | null {
  if (columns.length <= 1) {
    return null;
  }

  return (
    <Popover>
      <PopoverTrigger asChild>
        <Button
          type="button"
          variant="outline"
          size="sm"
          aria-label="Toggle visible columns"
          className="h-8 gap-1.5 rounded-md border-dashed bg-card px-2.5 text-xs font-medium shadow-2xs"
        >
          <Columns3 aria-hidden="true" className="h-3.5 w-3.5 text-muted-foreground" />
          <span>Columns</span>
          <span className="rounded-md bg-muted px-1.5 py-0.5 text-[0.6875rem] tabular-nums text-muted-foreground">
            {visibleKeys.size}/{columns.length}
          </span>
        </Button>
      </PopoverTrigger>
      <PopoverContent align="end" className="w-64 p-3">
        <div className="mb-2 flex items-center justify-between border-b border-border/70 pb-2">
          <span className="text-xs font-semibold text-foreground">Visible Columns</span>
          <Button
            type="button"
            variant="ghost"
            size="xs"
            onClick={onResetDefaults}
            className="h-6 gap-1 px-1.5 text-xs text-muted-foreground hover:text-foreground"
          >
            <RotateCcw aria-hidden="true" className="h-3 w-3" />
            <span>Reset</span>
          </Button>
        </div>
        <div className="scrollbar-thin max-h-64 space-y-1.5 overflow-y-auto pr-1">
          {columns.map((col) => {
            const checked = visibleKeys.has(col.key);
            const locked = col.primary;
            return (
              <label
                key={col.key}
                className={`flex items-center gap-2.5 rounded-md px-2 py-1.5 text-xs transition-colors ${
                  locked
                    ? 'cursor-not-allowed text-muted-foreground'
                    : 'cursor-pointer text-foreground hover:bg-muted/70'
                }`}
              >
                <Checkbox
                  checked={checked}
                  disabled={locked}
                  onCheckedChange={() => {
                    if (!locked) onToggleColumn(col.key);
                  }}
                />
                <span className="min-w-0 flex-1 truncate">{col.label}</span>
                {locked ? (
                  <span className="font-mono text-[0.625rem] uppercase text-muted-foreground">Key</span>
                ) : null}
              </label>
            );
          })}
        </div>
      </PopoverContent>
    </Popover>
  );
}

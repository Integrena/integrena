import { ChevronDown, ChevronRight } from 'lucide-react';
import React, { useId, useState } from 'react';

export interface TechnicalDetailsDisclosureProps {
  readonly label?: string;
  readonly summary?: string;
  readonly children: React.ReactNode;
}

export function TechnicalDetailsDisclosure({
  label = 'Technical Details',
  summary,
  children,
}: TechnicalDetailsDisclosureProps): React.JSX.Element {
  const [open, setOpen] = useState(false);
  const contentId = useId();

  return (
    <div className="rounded-lg border border-border bg-card/40">
      <button
        type="button"
        aria-expanded={open}
        aria-controls={contentId}
        onClick={() => setOpen((prev) => !prev)}
        className="flex w-full cursor-pointer items-center justify-between gap-3 px-4 py-2.5 text-left text-xs font-medium text-foreground transition-colors hover:bg-muted/40 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        <span className="flex items-center gap-2">
          {open ? (
            <ChevronDown aria-hidden="true" className="h-4 w-4 text-muted-foreground" />
          ) : (
            <ChevronRight aria-hidden="true" className="h-4 w-4 text-muted-foreground" />
          )}
          <span>{label}</span>
          {summary ? <span className="font-normal text-muted-foreground">({summary})</span> : null}
        </span>
        <span className="text-muted-foreground">{open ? 'Hide' : 'Show'}</span>
      </button>
      {open ? (
        <div id={contentId} className="border-t border-border p-4">
          {children}
        </div>
      ) : null}
    </div>
  );
}

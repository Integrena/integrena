import { Button } from '@integrena/ui';
import { LogOut } from 'lucide-react';
import React from 'react';

export interface CockpitSessionFooterProps {
  readonly cellId: string;
  readonly operatorDisplayName: string;
  readonly operatorInitial: string;
  readonly operatorRoleLabel: string;
  readonly showSignOut: boolean;
  readonly onSignOut: () => void;
}

export function CockpitSessionFooter({
  cellId,
  operatorDisplayName,
  operatorInitial,
  operatorRoleLabel,
  showSignOut,
  onSignOut,
}: CockpitSessionFooterProps): React.JSX.Element {
  return (
    <div className="space-y-2 border-t border-sidebar-border px-3 py-3 text-xs">
      <div className="flex items-center justify-between gap-2 px-1 text-[0.6875rem] text-muted-foreground">
        <span className="uppercase tracking-wider">Cell</span>
        <span title={cellId} className="truncate font-mono font-medium text-foreground/80">
          {cellId}
        </span>
      </div>

      <div className="flex items-center justify-between gap-2 px-1 pt-0.5">
        <div className="flex min-w-0 items-center gap-2.5">
          <div
            aria-hidden="true"
            className="flex h-7 w-7 shrink-0 items-center justify-center rounded-full bg-accent text-xs font-semibold text-brand-ink"
          >
            {operatorInitial}
          </div>
          <div className="min-w-0">
            <div
              title={operatorDisplayName}
              className="truncate text-xs font-medium leading-4 text-foreground"
            >
              {operatorDisplayName}
            </div>
            <div className="truncate text-[0.6875rem] leading-4 text-muted-foreground">
              {operatorRoleLabel}
            </div>
          </div>
        </div>
        {showSignOut ? (
          <Button
            type="button"
            variant="ghost"
            size="icon"
            aria-label="Sign out"
            title="Sign out"
            onClick={onSignOut}
            className="h-7 w-7 shrink-0 text-muted-foreground hover:bg-destructive/10 hover:text-destructive"
          >
            <LogOut aria-hidden="true" className="h-3.5 w-3.5" />
          </Button>
        ) : null}
      </div>
    </div>
  );
}

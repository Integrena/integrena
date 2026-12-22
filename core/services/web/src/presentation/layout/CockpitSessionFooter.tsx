import { Button } from '@integrena/ui';
import { LogOut } from 'lucide-react';
import React from 'react';

export interface CockpitSessionFooterProps {
  readonly utilityId: string;
  readonly operatorDisplayName: string;
  readonly operatorInitial: string;
  readonly operatorRoleLabel: string;
  readonly showSignOut: boolean;
  readonly onSignOut: () => void;
}

export function CockpitSessionFooter({
  utilityId,
  operatorDisplayName,
  operatorInitial,
  operatorRoleLabel,
  showSignOut,
  onSignOut,
}: CockpitSessionFooterProps): React.JSX.Element {
  return (
    <div className="space-y-2.5 border-t border-sidebar-border p-3 text-xs">
      <div className="rounded-lg border border-sidebar-border bg-muted/40 px-2.5 py-2">
        <div className="text-xs font-medium uppercase tracking-wider text-muted-foreground">
          Utility Cell
        </div>
        <div className="mt-0.5 truncate font-mono text-xs font-semibold text-foreground">
          {utilityId}
        </div>
      </div>

      <div className="flex items-center justify-between gap-2 px-0.5">
        <div className="flex min-w-0 items-center gap-2.5">
          <div
            aria-hidden="true"
            className="flex h-8 w-8 shrink-0 items-center justify-center rounded-full bg-primary text-xs font-semibold text-primary-foreground"
          >
            {operatorInitial}
          </div>
          <div className="min-w-0">
            <div
              title={operatorDisplayName}
              className="truncate text-xs font-medium text-foreground"
            >
              {operatorDisplayName}
            </div>
            <div className="truncate text-xs text-muted-foreground">{operatorRoleLabel}</div>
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

import { Button, Input, Skeleton, StatusBadge } from '@integrena/ui';
import type { ApiProblem } from '@integrena/ui/network';
import { ArrowRight, Search, Trash2 } from 'lucide-react';
import React from 'react';
import type { ActiveConnectionCard, ConnectionCategoryValue, ConnectionSpec } from '../../../domain';
import {
  ApiProblemBanner,
  type CockpitNavigateFn,
  ConnectorIcon,
  getCategoryBadgeClass,
  resolveConnectionStatusBadge,
} from '../../shared';

export interface ActiveConnectionsPanelProps {
  readonly connections: readonly ActiveConnectionCard[];
  readonly categoryLabels: Readonly<Record<ConnectionCategoryValue, string>>;
  readonly activeSearch: string;
  readonly onActiveSearchChange: (next: string) => void;
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly onRetry: () => void;
  readonly canAdmin: boolean;
  readonly onBrowseCatalog: () => void;
  readonly onRequestDelete: (conn: ConnectionSpec) => void;
  readonly onNavigate?: CockpitNavigateFn;
}

export function ActiveConnectionsPanel({
  connections,
  categoryLabels,
  activeSearch,
  onActiveSearchChange,
  isLoading,
  problem,
  onRetry,
  canAdmin,
  onBrowseCatalog,
  onRequestDelete,
  onNavigate,
}: ActiveConnectionsPanelProps): React.JSX.Element {
  return (
    <>
      <ApiProblemBanner problem={problem} onRetry={onRetry} />

      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div className="relative w-full max-w-sm">
          <Search
            aria-hidden="true"
            className="pointer-events-none absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground"
          />
          <Input
            aria-label="Search active connections"
            value={activeSearch}
            onChange={(e) => onActiveSearchChange(e.target.value)}
            placeholder="Search active connections by name, vendor, or status..."
            className="h-8 rounded-md bg-card pl-8 text-sm shadow-2xs"
          />
        </div>
        <span className="text-xs tabular-nums text-muted-foreground">
          {connections.length} configured
        </span>
      </div>

      {isLoading ? (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
          {Array.from({ length: 3 }, (_, idx) => (
            <Skeleton key={idx} className="h-40 w-full rounded-lg" />
          ))}
        </div>
      ) : connections.length === 0 ? (
        <div className="flex min-h-56 flex-col items-center justify-center rounded-lg border border-dashed border-border bg-muted/15 p-8 text-center">
          <h3 className="text-sm font-semibold text-foreground">No Active Connections</h3>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={onBrowseCatalog}
            className="mt-4"
          >
            Browse Catalog
          </Button>
        </div>
      ) : (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
          {connections.map((card) => {
            const conn = card.connection;
            const { label: statusLabel, tone: statusTone } = resolveConnectionStatusBadge(
              conn.status,
              conn.lastTestStatus,
            );

            return (
              <article
                key={conn.id}
                className="group relative flex flex-col justify-between rounded-lg border border-border bg-card p-4 text-left shadow-2xs transition-all duration-150 hover:border-primary/40 hover:bg-muted/15 hover:shadow-sm has-[.card-primary-action:focus-visible]:ring-2 has-[.card-primary-action:focus-visible]:ring-ring"
              >
                <header className="flex items-start justify-between gap-3">
                  <div className="flex min-w-0 items-start gap-3">
                    <ConnectorIcon connectorType={conn.vendor} label={conn.name} size="md" />
                    <div className="min-w-0">
                      <h3 className="line-clamp-2 text-sm font-semibold leading-snug text-foreground">
                        <button
                          type="button"
                          title={`Open ${conn.name}`}
                          onClick={() =>
                            onNavigate?.({
                              to: '/connections/$connectionId',
                              connectionId: conn.id,
                            })
                          }
                          className="card-primary-action cursor-pointer text-left text-sm font-semibold leading-snug text-foreground after:absolute after:inset-0 focus-visible:outline-none"
                        >
                          {conn.name}
                        </button>
                      </h3>
                      <div className="mt-1.5 flex flex-wrap items-center gap-1.5">
                        <span
                          className={`inline-flex items-center rounded border px-1.5 py-0.5 text-[0.6875rem] font-medium leading-none ${getCategoryBadgeClass(conn.category)}`}
                        >
                          {categoryLabels[conn.category] ?? conn.category}
                        </span>
                        <span className="truncate font-mono text-[0.6875rem] text-muted-foreground">
                          {conn.vendor}
                        </span>
                      </div>
                    </div>
                  </div>
                  <StatusBadge label={statusLabel} tone={statusTone} />
                </header>

                <footer className="mt-5 flex items-center justify-between">
                  <span className="font-mono text-[0.6875rem] uppercase tracking-wide text-muted-foreground">
                    {conn.authType}
                  </span>

                  <div className="flex items-center gap-1.5">
                    {canAdmin ? (
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        aria-label={`Delete ${conn.name}`}
                        onClick={() => onRequestDelete(conn)}
                        className="relative z-10 h-7 w-7 rounded-full p-0 text-muted-foreground opacity-0 transition-opacity group-hover:opacity-100 focus-visible:opacity-100 hover:bg-destructive/10 hover:text-destructive"
                      >
                        <Trash2 aria-hidden="true" className="h-3.5 w-3.5" />
                      </Button>
                    ) : null}
                    <span
                      aria-hidden="true"
                      className="inline-flex h-7 w-7 shrink-0 items-center justify-center rounded-full border border-border/80 bg-background text-muted-foreground transition-colors duration-150 group-hover:border-primary/40 group-hover:bg-accent group-hover:text-brand-ink"
                    >
                      <ArrowRight className="h-3.5 w-3.5 transition-transform duration-150 group-hover:translate-x-0.5" />
                    </span>
                  </div>
                </footer>
              </article>
            );
          })}
        </div>
      )}
    </>
  );
}

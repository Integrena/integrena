import { Button, Input, Skeleton, StatusBadge, StatusTone } from '@integrena/ui';
import type { ApiProblem } from '@integrena/ui/network';
import { Plus, Search } from 'lucide-react';
import React from 'react';
import {
  type ConnectionCategoryValue,
  type ConnectorCatalogItem,
  DiscoveryStrategy,
  type OnboardingCapabilityProfile,
} from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, ConnectorIcon, getCategoryBadgeClass } from '../../shared';

function resolvePrimaryCapabilityLabel(caps: OnboardingCapabilityProfile): string {
  if (caps.discoveryStrategy === DiscoveryStrategy.CURATED_CATALOG) return 'Connector Catalog';
  if (caps.supportsEntityDiscovery) return 'Live Discovery';
  if (caps.supportsTopicInspection) return 'Broker Topics';
  if (caps.supportsPathInspection) return 'File Drops';
  if (caps.supportsWebhookIngress) return 'Push Webhooks';
  return 'Managed';
}

export interface CatalogConnectionsPanelProps {
  readonly catalogItems: readonly ConnectorCatalogItem[];
  readonly connectedCountsByVendor: ReadonlyMap<string, number>;
  readonly categoryOrder: readonly ConnectionCategoryValue[];
  readonly categoryLabels: Readonly<Record<ConnectionCategoryValue, string>>;
  readonly catalogSearch: string;
  readonly onCatalogSearchChange: (next: string) => void;
  readonly categoryFilter: 'ALL' | ConnectionCategoryValue;
  readonly onCategoryFilterChange: (next: 'ALL' | ConnectionCategoryValue) => void;
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly onRetry: () => void;
  readonly canOperate: boolean;
  readonly onNavigate?: CockpitNavigateFn;
}

export function CatalogConnectionsPanel({
  catalogItems,
  connectedCountsByVendor,
  categoryOrder,
  categoryLabels,
  catalogSearch,
  onCatalogSearchChange,
  categoryFilter,
  onCategoryFilterChange,
  isLoading,
  problem,
  onRetry,
  canOperate,
  onNavigate,
}: CatalogConnectionsPanelProps): React.JSX.Element {
  return (
    <>
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div className="relative w-full max-w-sm">
          <Search
            aria-hidden="true"
            className="pointer-events-none absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground"
          />
          <Input
            aria-label="Search catalog connectors"
            value={catalogSearch}
            onChange={(e) => onCatalogSearchChange(e.target.value)}
            placeholder="Search connectors by name, category, or protocol..."
            className="h-8 rounded-md bg-card pl-8 text-sm shadow-2xs"
          />
        </div>

        <div className="flex flex-wrap gap-1.5">
          <Button
            type="button"
            size="sm"
            variant="outline"
            aria-pressed={categoryFilter === 'ALL'}
            onClick={() => onCategoryFilterChange('ALL')}
            className={`h-8 rounded-md px-2.5 text-xs shadow-none transition-colors ${
              categoryFilter === 'ALL'
                ? 'border-primary bg-primary font-medium text-primary-foreground hover:bg-primary/90 hover:text-primary-foreground'
                : 'border-border bg-background font-normal text-muted-foreground hover:bg-muted/60 hover:text-foreground'
            }`}
          >
            All
          </Button>
          {categoryOrder.map((category) => {
            const isSelected = categoryFilter === category;
            return (
              <Button
                key={category}
                type="button"
                size="sm"
                variant="outline"
                aria-pressed={isSelected}
                onClick={() => onCategoryFilterChange(category)}
                className={`h-8 rounded-md px-2.5 text-xs shadow-none transition-colors ${
                  isSelected
                    ? 'border-primary bg-primary font-medium text-primary-foreground hover:bg-primary/90 hover:text-primary-foreground'
                    : 'border-border bg-background font-normal text-muted-foreground hover:bg-muted/60 hover:text-foreground'
                }`}
              >
                {categoryLabels[category] ?? category}
              </Button>
            );
          })}
        </div>
      </div>

      <ApiProblemBanner problem={problem} onRetry={onRetry} />

      {isLoading ? (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
          {Array.from({ length: 6 }, (_, idx) => (
            <Skeleton key={idx} className="h-44 w-full rounded-lg" />
          ))}
        </div>
      ) : catalogItems.length === 0 ? (
        <div className="flex min-h-56 flex-col items-center justify-center rounded-lg border border-dashed border-border bg-muted/15 p-8 text-center">
          <h3 className="text-sm font-semibold text-foreground">No Connectors Found</h3>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => {
              onCatalogSearchChange('');
              onCategoryFilterChange('ALL');
            }}
            className="mt-4"
          >
            Clear Filters
          </Button>
        </div>
      ) : (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-3">
          {catalogItems.map((item) => {
            const connectedCount = connectedCountsByVendor.get(item.vendor.toLowerCase()) ?? 0;
            const isConnected = connectedCount > 0;
            return (
              <article
                key={item.vendor}
                className={`group relative flex flex-col justify-between rounded-lg border border-border bg-card p-4 text-left shadow-2xs transition-all duration-150 ${
                  canOperate
                    ? 'cursor-pointer hover:border-primary/40 hover:bg-muted/15 hover:shadow-sm has-[.card-primary-action:focus-visible]:ring-2 has-[.card-primary-action:focus-visible]:ring-ring'
                    : ''
                }`}
              >
                <div className="flex items-start justify-between gap-3">
                  <div className="flex min-w-0 items-start gap-3">
                    <ConnectorIcon connectorType={item.vendor} label={item.name} size="md" />
                    <div className="min-w-0">
                      <h3 className="truncate text-sm font-semibold leading-snug text-foreground">
                        {canOperate ? (
                          <button
                            type="button"
                            aria-label={`${isConnected ? 'Add another' : 'Connect'} ${item.name}`}
                            title={`${isConnected ? 'Add another' : 'Connect'} ${item.name}`}
                            onClick={() =>
                              onNavigate?.({ to: '/connections/new', vendor: item.vendor })
                            }
                            className="card-primary-action cursor-pointer text-left text-sm font-semibold leading-snug text-foreground after:absolute after:inset-0 focus-visible:outline-none"
                          >
                            {item.name}
                          </button>
                        ) : (
                          item.name
                        )}
                      </h3>
                      <div className="mt-1.5 flex flex-wrap items-center gap-1.5">
                        <span
                          className={`inline-flex items-center rounded border px-1.5 py-0.5 text-[0.6875rem] font-medium leading-none ${getCategoryBadgeClass(item.category)}`}
                        >
                          {categoryLabels[item.category] ?? item.category}
                        </span>
                        <span className="font-mono text-[0.6875rem] text-muted-foreground">
                          {item.vendor}
                        </span>
                      </div>
                    </div>
                  </div>
                  {isConnected ? (
                    <StatusBadge
                      label={`${connectedCount} Connected`}
                      tone={StatusTone.HEALTHY}
                    />
                  ) : null}
                </div>

                <div className="mt-5 flex items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-1.5">
                    <span className="font-mono text-[0.6875rem] uppercase tracking-wide text-muted-foreground">
                      {item.defaultAuthType}
                    </span>
                    <span className="rounded border border-border bg-muted/40 px-1.5 py-0.5 text-[0.6875rem] font-medium text-muted-foreground">
                      {resolvePrimaryCapabilityLabel(item.capabilities)}
                    </span>
                  </div>
                  {canOperate ? (
                    <span
                      aria-hidden="true"
                      className="inline-flex h-7 w-7 shrink-0 items-center justify-center rounded-full border border-border/80 bg-background text-muted-foreground transition-colors duration-150 group-hover:border-primary/40 group-hover:bg-accent group-hover:text-brand-ink"
                    >
                      <Plus className="h-3.5 w-3.5" />
                    </span>
                  ) : null}
                </div>
              </article>
            );
          })}
        </div>
      )}
    </>
  );
}

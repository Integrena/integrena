import { FormSection } from '@integrena/ui';
import React from 'react';
import type { ConnectorCatalogItem } from '../../../domain';
import { ConnectorIcon } from '../../shared';

export interface ConnectorTemplatePickerProps {
  readonly catalogItems: readonly ConnectorCatalogItem[];
  readonly selectedVendorKey: string | undefined;
  readonly onSelect: (item: ConnectorCatalogItem) => void;
}

export function ConnectorTemplatePicker({
  catalogItems,
  selectedVendorKey,
  onSelect,
}: ConnectorTemplatePickerProps): React.JSX.Element {
  return (
    <FormSection title="Select Connector">
      <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2 lg:grid-cols-3">
        {catalogItems.map((item) => {
          const isSelected = selectedVendorKey === item.vendor;
          return (
            <button
              key={item.vendor}
              type="button"
              aria-pressed={isSelected}
              onClick={() => onSelect(item)}
              className={`flex items-center gap-3 rounded-lg border p-3 text-left transition-all focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
                isSelected
                  ? 'border-brand-ink bg-accent/60 ring-1 ring-brand-ink/30'
                  : 'border-border bg-card hover:border-foreground/25 hover:bg-muted/40'
              }`}
            >
              <ConnectorIcon connectorType={item.vendor} label={item.name} size="sm" />
              <div className="min-w-0 flex-1">
                <div className="truncate text-sm font-semibold text-foreground">{item.name}</div>
                <div className="mt-0.5 flex items-center gap-1.5 font-mono text-xs text-muted-foreground">
                  <span>{item.category}</span>
                  <span>·</span>
                  <span>{item.protocol}</span>
                </div>
              </div>
            </button>
          );
        })}
      </div>
    </FormSection>
  );
}

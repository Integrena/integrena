import {
  Badge,
  FormGrid,
  FormRow,
  FormSection,
  Input,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import { Sparkles } from 'lucide-react';
import React from 'react';
import {
  type ConnectionCategoryValue,
  ConnectionProtocol,
  type ConnectionProtocolValue,
  type ConnectorCatalogItem,
  getProtocolEndpointMeta,
} from '../../../domain';
import { ConnectorIcon } from '../../shared';

export interface ConnectionSpecSectionProps {
  readonly selectedCatalog: ConnectorCatalogItem | undefined;
  readonly name: string;
  readonly onNameChange: (next: string) => void;
  readonly slug: string;
  readonly onSlugChange: (next: string) => void;
  readonly category: ConnectionCategoryValue;
  readonly categoryOptions: readonly ConnectionCategoryValue[];
  readonly onCategoryChange: (next: ConnectionCategoryValue) => void;
  readonly protocol: ConnectionProtocolValue;
  readonly onProtocolChange: (next: ConnectionProtocolValue) => void;
  readonly vendor: string;
  readonly onVendorChange: (next: string) => void;
  readonly endpointUrl: string;
  readonly onEndpointUrlChange: (next: string) => void;
}

export function ConnectionSpecSection({
  selectedCatalog,
  name,
  onNameChange,
  slug,
  onSlugChange,
  category,
  categoryOptions,
  onCategoryChange,
  protocol,
  onProtocolChange,
  vendor,
  onVendorChange,
  endpointUrl,
  onEndpointUrlChange,
}: ConnectionSpecSectionProps): React.JSX.Element {
  const endpointMeta = getProtocolEndpointMeta(protocol);

  return (
    <FormSection
      title="Connection Specification"
      actions={
        selectedCatalog ? (
          <div className="flex items-center gap-2">
            <ConnectorIcon
              connectorType={selectedCatalog.vendor}
              label={selectedCatalog.name}
              size="sm"
            />
            <Badge variant="secondary" className="gap-1 text-xs">
              <Sparkles aria-hidden="true" className="h-3 w-3 text-brand-ink" />
              <span>{selectedCatalog.name}</span>
            </Badge>
          </div>
        ) : undefined
      }
    >
      <FormGrid>
        <FormRow label="Connection Name" htmlFor="conn-name" required>
          <Input
            id="conn-name"
            placeholder="Primary ERP Production"
            value={name}
            onChange={(e) => onNameChange(e.target.value)}
            required
          />
        </FormRow>
        <FormRow label="Slug" htmlFor="conn-slug" required>
          <Input
            id="conn-slug"
            placeholder="primary-erp-prod"
            value={slug}
            onChange={(e) => onSlugChange(e.target.value)}
            className="font-mono"
            required
          />
        </FormRow>
        <FormRow label="Category" htmlFor="conn-category" required>
          <Select
            value={category}
            onValueChange={(v) => {
              if (v.trim().length > 0) onCategoryChange(v);
            }}
          >
            <SelectTrigger id="conn-category">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {categoryOptions.map((val) => (
                <SelectItem key={val} value={val}>
                  {val}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </FormRow>
        <FormRow label="Protocol" htmlFor="conn-protocol" required>
          <Select
            value={protocol}
            onValueChange={(v) => {
              const next = Object.values(ConnectionProtocol).find((item) => item === v);
              if (next) onProtocolChange(next);
            }}
          >
            <SelectTrigger id="conn-protocol">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {Object.values(ConnectionProtocol).map((val) => (
                <SelectItem key={val} value={val}>
                  {val}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </FormRow>
        <FormRow label="Vendor Key" htmlFor="conn-vendor" required>
          <Input
            id="conn-vendor"
            placeholder="connector_vendor"
            value={vendor}
            onChange={(e) => onVendorChange(e.target.value)}
            className="font-mono"
            required
          />
        </FormRow>
        <FormRow label={endpointMeta.label} htmlFor="conn-url" required>
          <Input
            id="conn-url"
            type={endpointMeta.inputType}
            placeholder={endpointMeta.placeholder}
            value={endpointUrl}
            onChange={(e) => onEndpointUrlChange(e.target.value)}
            className="font-mono"
            required
          />
        </FormRow>
      </FormGrid>
    </FormSection>
  );
}

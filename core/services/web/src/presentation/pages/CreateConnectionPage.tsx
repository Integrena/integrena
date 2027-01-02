import { PageHeader } from '@integrena/ui';
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useConnectorCatalog, useCreateConnection, useOperatorSession } from '../../application';
import {
  authTypeRequiresSecretRef,
  canOperateCockpit,
  ConnectionAuthType,
  type ConnectionAuthTypeValue,
  type ConnectionCategoryValue,
  ConnectionProtocol,
  type ConnectionProtocolValue,
  type ConnectorCatalogItem,
  getProtocolEndpointMeta,
  PlatformCapability,
  PlatformConnectionCategory,
  validateConnectionSpecFields,
} from '../../domain';
import { AccessRestrictedCard, ApiProblemBanner, type CockpitNavigateFn } from '../shared';
import { ConnectionAuthSection } from './connections/ConnectionAuthSection';
import { ConnectionSpecSection } from './connections/ConnectionSpecSection';
import { ConnectorTemplatePicker } from './connections/ConnectorTemplatePicker';

export interface CreateConnectionPageProps {
  readonly initialVendor?: string;
  readonly onNavigate: CockpitNavigateFn;
}

export function CreateConnectionPage({
  initialVendor,
  onNavigate,
}: CreateConnectionPageProps): React.JSX.Element {
  const catalogQuery = useConnectorCatalog();
  const createMutation = useCreateConnection();
  const session = useOperatorSession();
  const canOperate = canOperateCockpit(session.capabilities);

  const catalogItems = catalogQuery.data ?? [];
  const [selectedVendorKey, setSelectedVendorKey] = useState<string | undefined>(initialVendor);
  const selectedCatalog = useMemo(
    () => catalogItems.find((c) => c.vendor === selectedVendorKey),
    [catalogItems, selectedVendorKey],
  );

  const [vendor, setVendor] = useState(initialVendor || '');
  const [name, setName] = useState('');
  const [slug, setSlug] = useState('');
  const [category, setCategory] = useState<ConnectionCategoryValue>(
    PlatformConnectionCategory.GENERIC,
  );
  const [protocol, setProtocol] = useState<ConnectionProtocolValue>(ConnectionProtocol.REST);
  const [endpointUrl, setEndpointUrl] = useState(
    getProtocolEndpointMeta(ConnectionProtocol.REST).placeholder,
  );
  const [authType, setAuthType] = useState<ConnectionAuthTypeValue>(ConnectionAuthType.NONE);
  const [secretRef, setSecretRef] = useState('');
  const [mtlsCertPath, setMtlsCertPath] = useState('');
  const [validationError, setValidationError] = useState<string | null>(null);

  const categoryOptions = useMemo<readonly ConnectionCategoryValue[]>(() => {
    const merged = new Set<string>([
      ...Object.values(PlatformConnectionCategory),
      ...catalogItems.map((item) => item.category),
      category,
    ]);
    return Array.from(merged);
  }, [catalogItems, category]);

  const applyCatalogTemplate = useCallback((item: ConnectorCatalogItem): void => {
    setSelectedVendorKey(item.vendor);
    setVendor(item.vendor);
    setName(item.name);
    setSlug(`${item.vendor.replaceAll('_', '-')}-01`);
    setCategory(item.category);
    setProtocol(item.protocol);
    setEndpointUrl(item.sampleEndpointUrl || getProtocolEndpointMeta(item.protocol).placeholder);
    setAuthType(item.defaultAuthType);
    setValidationError(null);
  }, []);

  const appliedInitialVendorRef = useRef<string | null>(null);

  useEffect(() => {
    if (!initialVendor || !selectedCatalog) {
      return;
    }
    if (appliedInitialVendorRef.current === selectedCatalog.vendor) {
      return;
    }
    appliedInitialVendorRef.current = selectedCatalog.vendor;
    applyCatalogTemplate(selectedCatalog);
  }, [applyCatalogTemplate, initialVendor, selectedCatalog]);

  const handleSubmit = async (e: React.FormEvent<HTMLFormElement>): Promise<void> => {
    e.preventDefault();
    setValidationError(null);
    const trimmedVendor = vendor.trim().toLowerCase();
    if (!trimmedVendor) {
      setValidationError('Vendor key is required.');
      return;
    }
    const error = validateConnectionSpecFields({
      protocol,
      name,
      slug,
      requireSlug: true,
      endpointUrl,
      authType,
      secretRef,
      mtlsCertPath,
    });
    if (error) {
      setValidationError(error);
      return;
    }
    const result = await createMutation.mutateAsync({
      slug: slug.trim().toLowerCase(),
      name: name.trim(),
      category,
      vendor: trimmedVendor,
      protocol,
      endpointUrl: endpointUrl.trim(),
      authType,
      secretRef: authTypeRequiresSecretRef(authType) ? secretRef.trim() || null : null,
      mtlsCertPath: authType === ConnectionAuthType.MTLS ? mtlsCertPath.trim() || null : null,
    });
    if (result.ok) {
      onNavigate({ to: '/connections/$connectionId', connectionId: result.value.id });
    }
  };

  const problem = createMutation.data && !createMutation.data.ok ? createMutation.data.error : null;

  if (!canOperate) {
    return (
      <div className="space-y-6">
        <PageHeader
          title="Connect External Endpoint"
          backButton={{
            label: 'Back to Connections',
            onClick: () => onNavigate({ to: '/connections' }),
          }}
        />
        <AccessRestrictedCard
          title="Connection Provisioning Restricted"
          description="Creating or modifying external connections requires operator write privileges."
          requiredCapability={PlatformCapability.OPS_OPERATOR}
        />
      </div>
    );
  }

  return (
    <div className="space-y-6">
      <PageHeader
        title="New Connection"
        backButton={{
          label: 'Back to Connections',
          onClick: () => onNavigate({ to: '/connections' }),
        }}
      />

      <ApiProblemBanner problem={problem} titlePrefix="Create Connection Failed" />

      {!initialVendor && catalogItems.length > 0 ? (
        <ConnectorTemplatePicker
          catalogItems={catalogItems}
          selectedVendorKey={selectedVendorKey}
          onSelect={applyCatalogTemplate}
        />
      ) : null}

      <form onSubmit={(e) => void handleSubmit(e)} className="space-y-6">
        <ConnectionSpecSection
          selectedCatalog={selectedCatalog}
          name={name}
          onNameChange={setName}
          slug={slug}
          onSlugChange={setSlug}
          category={category}
          categoryOptions={categoryOptions}
          onCategoryChange={setCategory}
          protocol={protocol}
          onProtocolChange={setProtocol}
          vendor={vendor}
          onVendorChange={setVendor}
          endpointUrl={endpointUrl}
          onEndpointUrlChange={setEndpointUrl}
        />

        <ConnectionAuthSection
          authType={authType}
          onAuthTypeChange={setAuthType}
          secretRef={secretRef}
          onSecretRefChange={setSecretRef}
          mtlsCertPath={mtlsCertPath}
          onMtlsCertPathChange={setMtlsCertPath}
          validationError={validationError}
          isPending={createMutation.isPending}
          onCancel={() => onNavigate({ to: '/connections' })}
        />
      </form>
    </div>
  );
}

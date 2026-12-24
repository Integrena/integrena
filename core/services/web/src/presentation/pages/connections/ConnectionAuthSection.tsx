import {
  Badge,
  Button,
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
import { Lock } from 'lucide-react';
import React from 'react';
import {
  authTypeRequiresSecretRef,
  ConnectionAuthType,
  type ConnectionAuthTypeValue,
} from '../../../domain';

export interface ConnectionAuthSectionProps {
  readonly authType: ConnectionAuthTypeValue;
  readonly onAuthTypeChange: (next: ConnectionAuthTypeValue) => void;
  readonly secretRef: string;
  readonly onSecretRefChange: (next: string) => void;
  readonly mtlsCertPath: string;
  readonly onMtlsCertPathChange: (next: string) => void;
  readonly validationError: string | null;
  readonly isPending: boolean;
  readonly onCancel: () => void;
}

export function ConnectionAuthSection({
  authType,
  onAuthTypeChange,
  secretRef,
  onSecretRefChange,
  mtlsCertPath,
  onMtlsCertPathChange,
  validationError,
  isPending,
  onCancel,
}: ConnectionAuthSectionProps): React.JSX.Element {
  const requiresSecretRef = authTypeRequiresSecretRef(authType);
  const requiresMtlsCert = authType === ConnectionAuthType.MTLS;

  return (
    <FormSection
      title="Authentication & Secret References"
      actions={
        <Badge variant="outline" className="gap-1.5 text-xs font-medium text-muted-foreground">
          <Lock aria-hidden="true" className="h-3 w-3 text-brand-ink" />
          <span>Zero-Plaintext</span>
        </Badge>
      }
      footer={
        <>
          <Button type="button" variant="outline" onClick={onCancel}>
            Cancel
          </Button>
          <Button type="submit" disabled={isPending}>
            {isPending ? 'Creating…' : 'Save & Continue'}
          </Button>
        </>
      }
    >
      <FormGrid>
        <FormRow label="Auth Type" htmlFor="conn-auth-type" required>
          <Select
            value={authType}
            onValueChange={(v) => {
              const next = Object.values(ConnectionAuthType).find((item) => item === v);
              if (next) onAuthTypeChange(next);
            }}
          >
            <SelectTrigger id="conn-auth-type">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {Object.values(ConnectionAuthType).map((val) => (
                <SelectItem key={val} value={val}>
                  {val}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </FormRow>

        {requiresSecretRef ? (
          <FormRow label="Secret Reference Key" htmlFor="conn-secret-ref" required>
            <Input
              id="conn-secret-ref"
              placeholder="primary_erp_oauth"
              value={secretRef}
              onChange={(e) => onSecretRefChange(e.target.value)}
              className="font-mono"
              required
            />
          </FormRow>
        ) : null}

        {requiresMtlsCert ? (
          <FormRow label="mTLS Certificate Path" htmlFor="conn-mtls-path" required>
            <Input
              id="conn-mtls-path"
              placeholder="client.crt"
              value={mtlsCertPath}
              onChange={(e) => onMtlsCertPathChange(e.target.value)}
              className="font-mono"
              required
            />
          </FormRow>
        ) : null}
      </FormGrid>

      {validationError ? (
        <div
          role="alert"
          className="rounded-md border border-status-critical-border bg-status-critical-bg px-3 py-2 text-xs font-medium text-status-critical-fg"
        >
          {validationError}
        </div>
      ) : null}
    </FormSection>
  );
}

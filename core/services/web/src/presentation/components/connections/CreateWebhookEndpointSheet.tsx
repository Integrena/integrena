import {
  Button,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@integrena/ui';
import React, { useEffect, useId, useState } from 'react';
import {
  type CreateWebhookEndpointCommand,
  WebhookVerificationStrategy,
  type WebhookVerificationStrategyValue,
} from '../../../domain';

export interface CreateWebhookEndpointSheetProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly connectionId: string;
  readonly defaultSlug: string;
  readonly defaultName: string;
  readonly isPending: boolean;
  readonly onSubmit: (command: CreateWebhookEndpointCommand) => Promise<boolean>;
}

export function CreateWebhookEndpointSheet({
  open,
  onOpenChange,
  connectionId,
  defaultSlug,
  defaultName,
  isPending,
  onSubmit,
}: CreateWebhookEndpointSheetProps): React.JSX.Element {
  const idPrefix = useId();
  const slugId = `${idPrefix}-slug`;
  const nameId = `${idPrefix}-name`;
  const strategyId = `${idPrefix}-strategy`;
  const mtlsId = `${idPrefix}-mtls`;
  const secretId = `${idPrefix}-secret`;

  const [slug, setSlug] = useState(defaultSlug);
  const [name, setName] = useState(defaultName);
  const [strategy, setStrategy] = useState<WebhookVerificationStrategyValue>(
    WebhookVerificationStrategy.HMAC_SHA256,
  );
  const [secretRef, setSecretRef] = useState('');
  const [mtlsSubject, setMtlsSubject] = useState('');
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) {
      setSlug(defaultSlug);
      setName(defaultName);
      setStrategy(WebhookVerificationStrategy.HMAC_SHA256);
      setSecretRef('');
      setMtlsSubject('');
      setError(null);
    }
  }, [defaultName, defaultSlug, open]);

  const isMtls = strategy === WebhookVerificationStrategy.MUTUAL_TLS;

  const handleOpenChange = (next: boolean): void => {
    if (!next && isPending) return;
    onOpenChange(next);
  };

  const handleSubmit = async (e: React.FormEvent): Promise<void> => {
    e.preventDefault();
    setError(null);
    if (!slug.trim() || !name.trim()) {
      setError('Endpoint slug and display name are required.');
      return;
    }
    if (isMtls && !mtlsSubject.trim()) {
      setError('Allowed mTLS client subject DN is required for Mutual TLS verification.');
      return;
    }
    if (!isMtls && !secretRef.trim()) {
      setError('Primary Secret Ref is required for secret-based verification.');
      return;
    }
    const ok = await onSubmit({
      endpointSlug: slug.trim().toLowerCase(),
      name: name.trim(),
      verificationStrategy: strategy,
      primarySecretRef: isMtls ? null : secretRef.trim(),
      allowedMtlsSubject: isMtls ? mtlsSubject.trim() : null,
      boundConnectionId: connectionId,
    });
    if (ok) onOpenChange(false);
  };

  return (
    <Sheet open={open} onOpenChange={handleOpenChange}>
      <SheetContent side="right" className="flex w-full flex-col gap-0 p-0 sm:max-w-lg">
        <SheetHeader className="border-b border-border px-6 py-4 pr-12 text-left">
          <SheetTitle>New Webhook</SheetTitle>
          <SheetDescription>
            Create a signed webhook URL{' '}
            <code className="font-mono text-xs text-foreground">
              /api/v1/ingress/{slug || 'slug'}
            </code>{' '}
            for real-time Data Sync, Command triggers, or both.
          </SheetDescription>
        </SheetHeader>
        <form onSubmit={(e) => void handleSubmit(e)} className="flex min-h-0 flex-1 flex-col">
          <div className="scrollbar-thin flex-1 space-y-4 overflow-y-auto px-6 py-5">
            <div className="space-y-1.5">
              <Label htmlFor={slugId}>Endpoint Slug</Label>
              <Input
                id={slugId}
                value={slug}
                placeholder="oracle-mdm"
                className="font-mono"
                onChange={(e) => setSlug(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor={nameId}>Display Name</Label>
              <Input
                id={nameId}
                value={name}
                placeholder="Oracle MDM Webhook"
                onChange={(e) => setName(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor={strategyId}>Verification Strategy</Label>
              <Select
                value={strategy}
                onValueChange={(v) => setStrategy(v as WebhookVerificationStrategyValue)}
              >
                <SelectTrigger id={strategyId}>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value={WebhookVerificationStrategy.HMAC_SHA256}>
                    HMAC-SHA256
                  </SelectItem>
                  <SelectItem value={WebhookVerificationStrategy.BEARER_TOKEN}>
                    Bearer Token
                  </SelectItem>
                  <SelectItem value={WebhookVerificationStrategy.SHARED_HEADER_SECRET}>
                    Shared Header Secret
                  </SelectItem>
                  <SelectItem value={WebhookVerificationStrategy.MUTUAL_TLS}>
                    Mutual TLS
                  </SelectItem>
                </SelectContent>
              </Select>
            </div>
            {isMtls ? (
              <div className="space-y-1.5">
                <Label htmlFor={mtlsId}>Allowed mTLS Client Subject</Label>
                <Input
                  id={mtlsId}
                  value={mtlsSubject}
                  placeholder="CN=mdm.utility.internal"
                  className="font-mono"
                  onChange={(e) => setMtlsSubject(e.target.value)}
                />
              </div>
            ) : (
              <div className="space-y-1.5">
                <Label htmlFor={secretId}>Primary Secret Ref</Label>
                <Input
                  id={secretId}
                  value={secretRef}
                  placeholder="secret/oracle-mdm-hmac"
                  className="font-mono"
                  onChange={(e) => setSecretRef(e.target.value)}
                />
              </div>
            )}
            {error ? (
              <p
                role="alert"
                className="rounded-md border border-status-critical-border bg-status-critical-bg px-3 py-2 text-xs font-medium text-status-critical-fg"
              >
                {error}
              </p>
            ) : null}
          </div>
          <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3">
            <Button
              type="button"
              variant="outline"
              disabled={isPending}
              onClick={() => handleOpenChange(false)}
            >
              Cancel
            </Button>
            <Button type="submit" disabled={isPending}>
              {isPending ? 'Creating...' : 'Create Webhook'}
            </Button>
          </SheetFooter>
        </form>
      </SheetContent>
    </Sheet>
  );
}

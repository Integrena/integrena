import {
  Button,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@integrena/ui';
import React, { useEffect, useId, useState } from 'react';
import {
  type ConnectionEntityConfig,
  type CreateWebhookEventRouteCommand,
  WebhookDispatchMode,
  type WebhookDispatchModeValue,
  WebhookPayloadSemantic,
  type WebhookPayloadSemanticValue,
} from '../../../domain';
import { WebhookRouteFormFields } from './WebhookRouteFormFields';

const CORRELATION_KEY_PATH_RE = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$/;
const DEFAULT_EVENT_PATTERN = 'commands.batch.requested';
const DEFAULT_WORKFLOW_TARGET = 'platform.CommandBatchWorkflow';
const DEFAULT_SIGNAL_CORRELATION_PATH = 'external_command_id';

export interface AddWebhookRouteSheetProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly endpointName: string;
  readonly entities: readonly ConnectionEntityConfig[];
  readonly isPending: boolean;
  readonly onSubmit: (command: CreateWebhookEventRouteCommand) => Promise<boolean>;
}

export function AddWebhookRouteSheet({
  open,
  onOpenChange,
  endpointName,
  entities,
  isPending,
  onSubmit,
}: AddWebhookRouteSheetProps): React.JSX.Element {
  const idPrefix = useId();

  const [eventPattern, setEventPattern] = useState(DEFAULT_EVENT_PATTERN);
  const [semantic, setSemantic] = useState<WebhookPayloadSemanticValue>(
    WebhookPayloadSemantic.COMMAND,
  );
  const [dispatchMode, setDispatchMode] = useState<WebhookDispatchModeValue>(
    WebhookDispatchMode.START_WORKFLOW,
  );
  const [targetRef, setTargetRef] = useState(DEFAULT_WORKFLOW_TARGET);
  const [correlationKeyPath, setCorrelationKeyPath] = useState('');
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) {
      setEventPattern(DEFAULT_EVENT_PATTERN);
      setSemantic(WebhookPayloadSemantic.COMMAND);
      setDispatchMode(WebhookDispatchMode.START_WORKFLOW);
      setTargetRef(DEFAULT_WORKFLOW_TARGET);
      setCorrelationKeyPath('');
      setError(null);
    }
  }, [endpointName, open]);

  const handleOpenChange = (next: boolean): void => {
    if (!next && isPending) return;
    onOpenChange(next);
  };

  const handleSemanticChange = (next: WebhookPayloadSemanticValue): void => {
    setSemantic(next);
    setError(null);
    if (next === WebhookPayloadSemantic.DATA) {
      setDispatchMode(WebhookDispatchMode.SYNC_ENTITY);
      setCorrelationKeyPath('');
      setTargetRef(entities[0]?.id ?? '');
    } else {
      setDispatchMode(WebhookDispatchMode.START_WORKFLOW);
      setTargetRef(DEFAULT_WORKFLOW_TARGET);
    }
  };

  const handleDispatchModeChange = (next: WebhookDispatchModeValue): void => {
    setDispatchMode(next);
    setError(null);
    if (next === WebhookDispatchMode.SIGNAL_WORKFLOW && !correlationKeyPath.trim()) {
      setCorrelationKeyPath(DEFAULT_SIGNAL_CORRELATION_PATH);
    } else if (
      next === WebhookDispatchMode.START_WORKFLOW &&
      correlationKeyPath === DEFAULT_SIGNAL_CORRELATION_PATH
    ) {
      setCorrelationKeyPath('');
    }
  };

  const handleSubmit = async (e: React.FormEvent): Promise<void> => {
    e.preventDefault();
    setError(null);
    if (!eventPattern.trim() || !targetRef.trim()) {
      setError('Event pattern and target workflow/entity are required.');
      return;
    }
    const cleanPath = correlationKeyPath.trim();
    if (dispatchMode === WebhookDispatchMode.SIGNAL_WORKFLOW && !cleanPath) {
      setError('Signal Workflow routes require a dot-notation correlation key path.');
      return;
    }
    if (cleanPath && !CORRELATION_KEY_PATH_RE.test(cleanPath)) {
      setError(
        'Correlation key path must use dot notation (e.g. external_command_id or body.batch_id).',
      );
      return;
    }
    const ok = await onSubmit({
      eventPattern: eventPattern.trim(),
      payloadSemantic: semantic,
      dispatchMode,
      targetRef: targetRef.trim(),
      correlationKeyPath: cleanPath || null,
      priority: 50,
      isActive: true,
    });
    if (ok) onOpenChange(false);
  };

  return (
    <Sheet open={open} onOpenChange={handleOpenChange}>
      <SheetContent side="right" className="flex w-full flex-col gap-0 p-0 sm:max-w-lg">
        <SheetHeader className="border-b border-border px-6 py-4 pr-12 text-left">
          <SheetTitle>Add Webhook Route</SheetTitle>
          <SheetDescription>
            Map an incoming event pattern on &ldquo;{endpointName}&rdquo; to a Data Sync entity or a
            Command workflow.
          </SheetDescription>
        </SheetHeader>
        <form onSubmit={(e) => void handleSubmit(e)} className="flex min-h-0 flex-1 flex-col">
          <div className="scrollbar-thin flex-1 space-y-4 overflow-y-auto px-6 py-5">
            <WebhookRouteFormFields
              idPrefix={idPrefix}
              entities={entities}
              eventPattern={eventPattern}
              semantic={semantic}
              dispatchMode={dispatchMode}
              targetRef={targetRef}
              correlationKeyPath={correlationKeyPath}
              defaultWorkflowTarget={DEFAULT_WORKFLOW_TARGET}
              defaultSignalCorrelationPath={DEFAULT_SIGNAL_CORRELATION_PATH}
              onEventPatternChange={setEventPattern}
              onSemanticChange={handleSemanticChange}
              onDispatchModeChange={handleDispatchModeChange}
              onTargetRefChange={setTargetRef}
              onCorrelationKeyPathChange={setCorrelationKeyPath}
            />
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
              {isPending ? 'Adding...' : 'Add Route'}
            </Button>
          </SheetFooter>
        </form>
      </SheetContent>
    </Sheet>
  );
}

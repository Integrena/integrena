import {
  type ApiProblem,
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
  Textarea,
} from '@integrena/ui';
import React, { useId, useState } from 'react';
import { useSendTestNotification } from '../../../application';
import { NotificationSeverity, type NotificationSeverityValue } from '../../../domain';
import { ApiProblemBanner } from '../../shared';
import { SEVERITY_VALUES } from './notification-constants';

export interface SendTestAlertSheetProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
}

export function SendTestAlertSheet({
  open,
  onOpenChange,
}: SendTestAlertSheetProps): React.JSX.Element {
  const sendTest = useSendTestNotification();
  const severitySelectId = useId();

  const [eventType, setEventType] = useState('platform.system.test_alert');
  const [severity, setSeverity] = useState<NotificationSeverityValue>(NotificationSeverity.HIGH);
  const [title, setTitle] = useState('Test Operational Alert');
  const [summary, setSummary] = useState('Operator-triggered test alert from Operations Cockpit.');
  const [problem, setProblem] = useState<ApiProblem | null>(null);
  const [validationError, setValidationError] = useState<string | null>(null);

  const handleConfirm = async () => {
    const trimmedEvent = eventType.trim();
    if (!trimmedEvent) {
      setValidationError('Event Type is required.');
      return;
    }
    setValidationError(null);
    setProblem(null);
    try {
      const res = await sendTest.mutateAsync({
        eventType: trimmedEvent,
        severity,
        title: title.trim() || 'Test Operational Alert',
        summary: summary.trim() || 'Operator-triggered test alert.',
      });
      if (res.ok) {
        onOpenChange(false);
      } else {
        setProblem(res.error);
      }
    } catch (error) {
      setProblem({
        code: 'NETWORK_FAILURE',
        status: 0,
        message: error instanceof Error ? error.message : 'Unable to dispatch test alert.',
      });
    }
  };

  return (
    <Sheet
      open={open}
      onOpenChange={(next) => {
        if (!next && !sendTest.isPending) {
          setProblem(null);
          setValidationError(null);
          onOpenChange(false);
        }
      }}
    >
      <SheetContent side="right" className="flex w-full flex-col gap-0 p-0 sm:max-w-lg">
        <SheetHeader className="border-b border-border px-6 py-4 pr-12 text-left">
          <SheetTitle>Send Test Operational Alert</SheetTitle>
          <SheetDescription>
            Dispatches a test alert through active notification rules. Recorded in the operator
            audit log.
          </SheetDescription>
        </SheetHeader>
        <div className="scrollbar-thin flex-1 space-y-4 overflow-y-auto px-6 py-5">
          <ApiProblemBanner problem={problem} titlePrefix="Unable to Dispatch Test Alert" />
          {validationError ? (
            <p
              role="alert"
              className="rounded-md border border-status-critical-border bg-status-critical-bg px-3 py-2 text-xs text-status-critical-fg"
            >
              {validationError}
            </p>
          ) : null}
          <div className="space-y-1.5">
            <Label htmlFor="test-event-type">Event Type</Label>
            <Input
              id="test-event-type"
              maxLength={128}
              className="font-mono"
              value={eventType}
              onChange={(e) => {
                setEventType(e.target.value);
                if (validationError) setValidationError(null);
              }}
            />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor={severitySelectId}>Severity</Label>
            <Select
              value={severity}
              onValueChange={(v) => {
                const parsed = SEVERITY_VALUES.find((item) => item === v);
                if (parsed) setSeverity(parsed);
              }}
            >
              <SelectTrigger id={severitySelectId} aria-label="Test alert severity">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={NotificationSeverity.INFO}>INFO</SelectItem>
                <SelectItem value={NotificationSeverity.WARNING}>WARNING</SelectItem>
                <SelectItem value={NotificationSeverity.HIGH}>HIGH</SelectItem>
                <SelectItem value={NotificationSeverity.CRITICAL}>CRITICAL</SelectItem>
              </SelectContent>
            </Select>
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="test-alert-title">Title</Label>
            <Input
              id="test-alert-title"
              maxLength={200}
              value={title}
              onChange={(e) => setTitle(e.target.value)}
            />
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="test-alert-summary">Summary</Label>
            <Textarea
              id="test-alert-summary"
              rows={3}
              maxLength={500}
              value={summary}
              onChange={(e) => setSummary(e.target.value)}
            />
          </div>
        </div>
        <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3">
          <Button
            type="button"
            variant="outline"
            disabled={sendTest.isPending}
            onClick={() => onOpenChange(false)}
          >
            Cancel
          </Button>
          <Button
            type="button"
            disabled={sendTest.isPending || eventType.trim().length === 0}
            onClick={() => void handleConfirm()}
          >
            {sendTest.isPending ? 'Dispatching…' : 'Dispatch Test Alert'}
          </Button>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  );
}

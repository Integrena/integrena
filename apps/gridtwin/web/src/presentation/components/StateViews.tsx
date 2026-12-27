/** Reusable 4-state resilience primitives (Loading Skeleton, Error Banner w/ remediation_hint, Empty State). */

import { AlertCircle, RefreshCw } from 'lucide-react';
import type React from 'react';
import {
  Alert,
  AlertDescription,
  AlertTitle,
  Button,
  Card,
  CardContent,
  Skeleton,
} from '@integrena/ui';
import { TwinApiError } from '@/ports/twin-client';

export function LoadingView({ label = 'Loading GridTwin telemetry' }: { readonly label?: string }) {
  return (
    <div aria-busy="true" aria-label={label} className="space-y-4">
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <Skeleton className="h-24 w-full rounded-lg" />
        <Skeleton className="h-24 w-full rounded-lg" />
        <Skeleton className="h-24 w-full rounded-lg" />
        <Skeleton className="h-24 w-full rounded-lg" />
      </div>
      <Skeleton className="h-64 w-full rounded-lg" />
    </div>
  );
}

export interface ErrorBannerProps {
  readonly error: unknown;
  readonly onRetry?: () => void;
  readonly title?: string;
}

export function ErrorBanner({
  error,
  onRetry,
  title = 'GridTwin Control Plane Error',
}: ErrorBannerProps) {
  const message =
    error instanceof TwinApiError
      ? `${error.code}: ${error.message}`
      : error instanceof Error
        ? error.message
        : 'Unexpected error communicating with GridTwin.';
  const hint =
    error instanceof TwinApiError
      ? error.remediationHint
      : 'Confirm GridTwin is running on http://127.0.0.1:9100 and retry.';

  return (
    <Alert variant="destructive">
      <AlertCircle aria-hidden="true" className="h-4 w-4" />
      <AlertTitle>{title}</AlertTitle>
      <AlertDescription className="mt-1 space-y-2">
        <p>{message}</p>
        <p className="text-xs opacity-90">
          <strong>Remediation:</strong> {hint}
        </p>
        {onRetry ? (
          <Button type="button" variant="outline" size="sm" onClick={onRetry}>
            <RefreshCw aria-hidden="true" className="mr-1.5 h-3.5 w-3.5" />
            Retry
          </Button>
        ) : null}
      </AlertDescription>
    </Alert>
  );
}

export interface EmptyStateProps {
  readonly title: string;
  readonly description: string;
  readonly action?: React.ReactNode;
}

export function EmptyState({ title, description, action }: EmptyStateProps) {
  return (
    <Card>
      <CardContent className="flex flex-col items-center justify-center gap-2 py-12 text-center">
        <h2 className="text-base font-semibold text-foreground">{title}</h2>
        <p className="max-w-md text-sm text-muted-foreground">{description}</p>
        {action ? <div className="mt-2">{action}</div> : null}
      </CardContent>
    </Card>
  );
}

import { AlertCircle, Lightbulb, RefreshCw } from 'lucide-react';
import * as React from 'react';
import { Alert, AlertDescription, AlertTitle } from './alert';
import { Button } from './button';
import { Card, CardContent } from './card';
import { Skeleton } from './skeleton';

export interface PageLoadingSkeletonProps {
  readonly label?: string;
}

export function PageLoadingSkeleton({
  label = 'Loading view',
}: PageLoadingSkeletonProps): React.JSX.Element {
  return (
    <div role="status" aria-busy="true" aria-label={label} className="space-y-4">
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

export interface PageErrorBannerProps {
  readonly title: React.ReactNode;
  readonly message: React.ReactNode;
  readonly remediationHint?: React.ReactNode;
  readonly onRetry?: () => void;
  readonly children?: React.ReactNode;
}

export function PageErrorBanner({
  title,
  message,
  remediationHint,
  onRetry,
  children,
}: PageErrorBannerProps): React.JSX.Element {
  return (
    <Alert
      variant="destructive"
      className="rounded-lg border-status-critical-border bg-status-critical-bg text-status-critical-fg"
    >
      <AlertCircle aria-hidden="true" className="h-4 w-4" />
      <AlertTitle className="flex flex-wrap items-center justify-between gap-2 font-semibold">
        <span>{title}</span>
        {onRetry ? (
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={onRetry}
            className="h-7 gap-1.5 text-xs"
          >
            <RefreshCw aria-hidden="true" className="h-3.5 w-3.5" />
            <span>Retry</span>
          </Button>
        ) : null}
      </AlertTitle>
      <AlertDescription className="mt-1 space-y-2">
        <p>{message}</p>
        {remediationHint ? (
          <div className="flex items-start gap-2 rounded-lg border border-status-warning-border bg-status-warning-bg px-3 py-2 text-xs text-status-warning-fg">
            <Lightbulb aria-hidden="true" className="mt-0.5 h-3.5 w-3.5 shrink-0" />
            <span>
              <strong>Remediation:</strong> {remediationHint}
            </span>
          </div>
        ) : null}
        {children}
      </AlertDescription>
    </Alert>
  );
}

export interface PageEmptyStateProps {
  readonly title: string;
  readonly description: string;
  readonly action?: React.ReactNode;
}

export function PageEmptyState({
  title,
  description,
  action,
}: PageEmptyStateProps): React.JSX.Element {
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

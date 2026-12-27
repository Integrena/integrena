import { type ApiProblem, CopyableIdPill, PageErrorBanner } from '@integrena/ui';
import React from 'react';

export interface ApiProblemBannerProps {
  readonly problem: ApiProblem | null;
  readonly onRetry?: () => void;
  readonly titlePrefix?: string;
}

function FieldErrorList({
  fieldErrors,
}: {
  readonly fieldErrors: Readonly<Record<string, string>> | undefined;
}): React.JSX.Element | null {
  if (!fieldErrors) {
    return null;
  }
  const entries = Object.entries(fieldErrors);
  if (entries.length === 0) {
    return null;
  }
  return (
    <ul className="mt-2 list-inside list-disc space-y-0.5 text-xs">
      {entries.map(([field, msg]) => (
        <li key={field}>
          <span className="font-mono font-semibold">{field}</span>: {msg}
        </li>
      ))}
    </ul>
  );
}

export function ApiProblemBanner({
  problem,
  onRetry,
  titlePrefix = 'Operational Request Failed',
}: ApiProblemBannerProps): React.JSX.Element | null {
  if (!problem) {
    return null;
  }

  const codeDisplay = problem.serverCode ?? problem.code;
  const isAuthzUnavailable =
    problem.status === 503 &&
    (codeDisplay === 'AUTHZ_UNAVAILABLE' || codeDisplay === 'SERVICE_UNAVAILABLE');
  const heading = isAuthzUnavailable
    ? 'Authorization Runtime Unavailable (Fail-Closed)'
    : titlePrefix;

  return (
    <PageErrorBanner
      title={`${heading} (${codeDisplay})`}
      message={problem.message}
      remediationHint={problem.remediationHint}
      onRetry={onRetry}
    >
      <FieldErrorList fieldErrors={problem.fieldErrors} />
      {problem.correlationId || problem.retryAfterSeconds !== undefined ? (
        <div className="flex flex-wrap items-center gap-2 pt-1 text-xs">
          {problem.correlationId ? (
            <CopyableIdPill value={problem.correlationId} prefixLabel="Correlation" />
          ) : null}
          {problem.retryAfterSeconds !== undefined ? (
            <span className="rounded-md border border-status-warning-border bg-status-warning-bg px-2 py-0.5 font-mono text-status-warning-fg">
              Retry-After: {problem.retryAfterSeconds}s
            </span>
          ) : null}
        </div>
      ) : null}
    </PageErrorBanner>
  );
}

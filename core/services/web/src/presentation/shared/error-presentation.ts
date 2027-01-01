/**
 * First-class, plain-English failure presentation for Customer Support.
 *
 * Keeps screaming snake-case codes out of primary banners (they remain in
 * Technical Details for engineers) and explains what failed, why, and what to do.
 */

export interface SupportFailureExplanation {
  readonly headline: string;
  readonly reason: string;
  readonly action: string | null;
}

export interface SupportFailureInput {
  readonly code?: string | null;
  readonly detail?: string | null;
  readonly httpStatusCode?: number | null;
  readonly targetSystem?: string | null;
}

interface ErrorRule {
  readonly headline: string;
  readonly defaultReason: string;
  readonly action: string | null;
}

interface HttpRuleTemplate {
  readonly headline: string;
  readonly reason: (app: string) => string;
  readonly action: (app: string) => string;
}

const KNOWN_PLATFORM_ERROR_RULES: Readonly<Record<string, ErrorRule>> = {
  UPSTREAM_TARGET_AUTH_REJECTED: {
    headline: 'Connection credentials rejected',
    defaultReason: 'The destination app rejected the configured login credentials.',
    action: 'Update or test the credentials in Connections, then click Replay.',
  },
  TARGET_CONNECTION_NOT_FOUND: {
    headline: 'Destination app connection missing',
    defaultReason: 'The destination app connection is missing or not configured.',
    action: 'Verify the connection in Connections, then click Replay.',
  },
  OUTBOUND_ADAPTER_NOT_REGISTERED: {
    headline: 'Outbound sync not configured for this app',
    defaultReason: 'This destination app is not yet configured to receive updates.',
    action: 'Check the app setup in Connections.',
  },
  INVALID_INBOUND_COMMAND: {
    headline: 'Invalid update received',
    defaultReason: 'The incoming payload was unreadable or missing required fields.',
    action: 'Fix the payload sent by the source app and resend.',
  },
  DELIVERY_ERROR: {
    headline: 'Could not deliver update',
    defaultReason: 'The destination app did not accept this update.',
    action: 'Review the response details below and click Replay once resolved.',
  },
  QUARANTINED_EVENT: {
    headline: 'Incoming update could not be processed',
    defaultReason: 'The incoming payload failed validation and was quarantined.',
    action: 'Inspect the payload below, fix the source data, and resend.',
  },
};

const AUTH_HTTP_RULE: HttpRuleTemplate = {
  headline: 'Connection credentials rejected',
  reason: (app) => `${app} rejected the connection credentials (authentication failed).`,
  action: (app) => `Update or test credentials for ${app} in Connections, then click Replay.`,
};

const INVALID_DATA_HTTP_RULE: HttpRuleTemplate = {
  headline: 'Destination app rejected invalid data',
  reason: (app) => `${app} rejected one or more fields in this record.`,
  action: () => 'Check the response details below, fix the data, and click Replay.',
};

const TIMEOUT_HTTP_RULE: HttpRuleTemplate = {
  headline: 'Destination app timed out',
  reason: (app) => `${app} did not respond in time.`,
  action: () => 'Wait a moment and click Replay — no data was lost.',
};

const HTTP_STATUS_RULES: Readonly<Record<number, HttpRuleTemplate>> = {
  400: INVALID_DATA_HTTP_RULE,
  401: AUTH_HTTP_RULE,
  403: AUTH_HTTP_RULE,
  404: {
    headline: 'Record not found in destination app',
    reason: (app) => `${app} could not find this record.`,
    action: (app) => `Verify the record exists in ${app}, or run an Initial Push to recreate it.`,
  },
  408: TIMEOUT_HTTP_RULE,
  422: INVALID_DATA_HTTP_RULE,
  429: {
    headline: 'Destination app rate limit reached',
    reason: (app) => `${app} temporarily limited incoming requests.`,
    action: () => 'Wait a moment and click Replay — no data was lost.',
  },
  504: TIMEOUT_HTTP_RULE,
};

function ruleForHttpStatus(status: number, appLabel: string): ErrorRule {
  const exact = HTTP_STATUS_RULES[status];
  if (exact) {
    return {
      headline: exact.headline,
      defaultReason: exact.reason(appLabel),
      action: exact.action(appLabel),
    };
  }
  if (status >= 500) {
    return {
      headline: 'Destination app temporarily unavailable',
      defaultReason: `${appLabel} is temporarily unavailable (service error).`,
      action: `Wait until ${appLabel} is back online, then click Replay — no data was lost.`,
    };
  }
  return {
    headline: 'Could not deliver update',
    defaultReason: `${appLabel} could not accept this update (status ${status}).`,
    action: 'Review the response details below and click Replay once resolved.',
  };
}

function parseHttpStatusFromCode(code: string): number | null {
  const match = /^UPSTREAM_HTTP_(\d{3})$/.exec(code);
  return match?.[1] ? Number(match[1]) : null;
}

function humanizeCode(code: string): string {
  const words = code
    .trim()
    .toLowerCase()
    .split(/[_\s-]+/)
    .filter(Boolean);
  if (words.length === 0) return 'Sync failed';
  const joined = words.join(' ');
  return joined.charAt(0).toUpperCase() + joined.slice(1);
}

export function formatSupportFailure(input: SupportFailureInput): SupportFailureExplanation {
  const cleanCode = input.code?.trim().toUpperCase() ?? '';
  const cleanDetail = input.detail?.trim() ?? '';
  const appLabel = input.targetSystem?.trim() || 'The destination app';

  const statusFromCode = cleanCode ? parseHttpStatusFromCode(cleanCode) : null;
  const effectiveStatus = input.httpStatusCode ?? statusFromCode;

  const matchedRule: ErrorRule =
    KNOWN_PLATFORM_ERROR_RULES[cleanCode] ??
    (effectiveStatus !== null && effectiveStatus >= 400
      ? ruleForHttpStatus(effectiveStatus, appLabel)
      : {
          headline: cleanCode ? humanizeCode(cleanCode) : 'Sync failed',
          defaultReason: 'An error stopped this step from completing.',
          action: null,
        });

  const reason = cleanDetail || matchedRule.defaultReason;
  const showAction =
    matchedRule.action &&
    !reason.toLowerCase().includes('replay') &&
    !reason.toLowerCase().includes('connections') &&
    !reason.toLowerCase().includes('resend')
      ? matchedRule.action
      : null;

  return {
    headline: matchedRule.headline,
    reason,
    action: showAction,
  };
}

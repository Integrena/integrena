import http from 'k6/http';
import crypto from 'k6/crypto';

export const PROFILE = (__ENV.K6_PROFILE || 'local').toLowerCase();
export const API_BASE_URL = (__ENV.API_BASE_URL || 'http://host.docker.internal:8000').replace(
  /\/$/,
  '',
);
export const KEYCLOAK_TOKEN_URL =
  __ENV.KEYCLOAK_TOKEN_URL ||
  'http://host.docker.internal:8088/realms/integrena/protocol/openid-connect/token';
export const KEYCLOAK_CLIENT_ID = __ENV.KEYCLOAK_CLIENT_ID || 'integrena-web-cockpit';
export const OPERATOR_USERNAME = __ENV.OPERATOR_USERNAME || 'admin@utility.local';
export const OPERATOR_PASSWORD = __ENV.OPERATOR_PASSWORD || '';
export const OPERATOR_TOKEN = __ENV.OPERATOR_TOKEN || '';
export const WEBHOOK_SECRET = __ENV.WEBHOOK_SECRET || '';
export const WEBHOOK_SLUG = __ENV.WEBHOOK_SLUG || 'gridtwin-sap-isu-realtime';

export const SUMMARY_TREND_STATS = ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'];

/**
 * Calibration profiles scale VU / RPS / duration for local (single-worker uvicorn --reload
 * over Docker Desktop bridge), CI, and prod hardware, while keeping the 99.9% uptime
 * threshold (`http_req_failed: rate<0.001`) IDENTICAL across all environments.
 */
export const PROFILE_RATES = {
  local: {
    webhookRate: 40,
    webhookDuration: '15s',
    webhookPreVus: 15,
    webhookMaxVus: 40,
    webhookP95Ms: 400,
    webhookP99Ms: 800,
    catalogRate: 30,
    catalogDuration: '15s',
    catalogPreVus: 10,
    catalogMaxVus: 30,
    catalogP95Ms: 150,
    catalogP99Ms: 300,
    soakDuration: '30s',
    soakWebhookRate: 20,
    soakCatalogRate: 15,
    soakLineageRate: 5,
    soakHealthRate: 5,
  },
  ci: {
    webhookRate: 250,
    webhookDuration: '20s',
    webhookPreVus: 50,
    webhookMaxVus: 150,
    webhookP95Ms: 250,
    webhookP99Ms: 500,
    catalogRate: 100,
    catalogDuration: '20s',
    catalogPreVus: 30,
    catalogMaxVus: 100,
    catalogP95Ms: 150,
    catalogP99Ms: 300,
    soakDuration: '2m',
    soakWebhookRate: 100,
    soakCatalogRate: 50,
    soakLineageRate: 20,
    soakHealthRate: 15,
  },
  prod: {
    webhookRate: 1000,
    webhookDuration: '60s',
    webhookPreVus: 150,
    webhookMaxVus: 400,
    webhookP95Ms: 250,
    webhookP99Ms: 500,
    catalogRate: 200,
    catalogDuration: '60s',
    catalogPreVus: 60,
    catalogMaxVus: 200,
    catalogP95Ms: 150,
    catalogP99Ms: 300,
    soakDuration: '60m',
    soakWebhookRate: 300,
    soakCatalogRate: 100,
    soakLineageRate: 40,
    soakHealthRate: 20,
  },
};

export function activeRates() {
  return PROFILE_RATES[PROFILE] || PROFILE_RATES.local;
}

export function fetchOperatorToken() {
  if (OPERATOR_TOKEN) {
    return OPERATOR_TOKEN;
  }
  if (!OPERATOR_PASSWORD) {
    throw new Error(
      'OPERATOR_TOKEN or OPERATOR_PASSWORD must be provided via environment for authenticated k6 runs.',
    );
  }
  const resp = http.post(
    KEYCLOAK_TOKEN_URL,
    {
      grant_type: 'password',
      client_id: KEYCLOAK_CLIENT_ID,
      username: OPERATOR_USERNAME,
      password: OPERATOR_PASSWORD,
    },
    { tags: { name: 'keycloak_token' } },
  );
  if (resp.status !== 200) {
    throw new Error(`Keycloak token fetch failed: HTTP ${resp.status} ${resp.body}`);
  }
  const data = resp.json();
  return String(data.access_token);
}

export function signWebhookHeaders(bodyStr, idempotencyKey) {
  if (!WEBHOOK_SECRET) {
    throw new Error('WEBHOOK_SECRET must be provided via environment for signed webhook k6 runs.');
  }
  const ts = Math.floor(Date.now() / 1000);
  const signature = crypto.hmac('sha256', WEBHOOK_SECRET, `${ts}.${bodyStr}`, 'hex');
  return {
    'Content-Type': 'application/json',
    'X-Integrena-Timestamp': String(ts),
    'X-Integrena-Signature': signature,
    'X-Idempotency-Key': idempotencyKey,
  };
}

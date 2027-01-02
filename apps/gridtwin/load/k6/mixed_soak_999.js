import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';
import {
  API_BASE_URL,
  SUMMARY_TREND_STATS,
  WEBHOOK_SLUG,
  activeRates,
  fetchOperatorToken,
  signWebhookHeaders,
} from './_config.js';

const rates = activeRates();
const RUN_TAG = String(Date.now());

export const options = {
  summaryTrendStats: SUMMARY_TREND_STATS,
  scenarios: {
    health_probes: {
      executor: 'constant-arrival-rate',
      exec: 'runHealthProbe',
      rate: rates.soakHealthRate,
      timeUnit: '1s',
      duration: rates.soakDuration,
      preAllocatedVUs: 5,
      maxVUs: 20,
    },
    catalog_reads: {
      executor: 'constant-arrival-rate',
      exec: 'runCatalogRead',
      rate: rates.soakCatalogRate,
      timeUnit: '1s',
      duration: rates.soakDuration,
      preAllocatedVUs: 10,
      maxVUs: 40,
    },
    lineage_reads: {
      executor: 'constant-arrival-rate',
      exec: 'runLineageRead',
      rate: rates.soakLineageRate,
      timeUnit: '1s',
      duration: rates.soakDuration,
      preAllocatedVUs: 10,
      maxVUs: 40,
    },
    webhook_ingress: {
      executor: 'constant-arrival-rate',
      exec: 'runWebhookIngress',
      rate: rates.soakWebhookRate,
      timeUnit: '1s',
      duration: rates.soakDuration,
      preAllocatedVUs: 15,
      maxVUs: 60,
    },
  },
  thresholds: {
    // Hard 99.9% uptime SLA across all mixed traffic
    http_req_failed: ['rate<0.001'],
    checks: ['rate>0.999'],
    'http_req_duration{scenario:health_probes}': ['p(95)<50'],
    'http_req_duration{scenario:catalog_reads}': ['p(95)<200'],
    'http_req_duration{scenario:lineage_reads}': ['p(95)<500'],
    'http_req_duration{scenario:webhook_ingress}': ['p(95)<300'],
  },
};

export function setup() {
  return { token: fetchOperatorToken() };
}

export function runHealthProbe() {
  const health = http.get(`${API_BASE_URL}/healthz`, { tags: { endpoint: 'healthz' } });
  const ready = http.get(`${API_BASE_URL}/readyz`, { tags: { endpoint: 'readyz' } });
  check(health, { 'healthz 200': (r) => r.status === 200 });
  check(ready, { 'readyz 200': (r) => r.status === 200 });
}

export function runCatalogRead(data) {
  const resp = http.get(`${API_BASE_URL}/api/v1/workflows/catalog`, {
    headers: { Authorization: `Bearer ${data.token}` },
    tags: { endpoint: 'workflows_catalog' },
  });
  check(resp, { 'catalog 200': (r) => r.status === 200 });
}

export function runLineageRead(data) {
  const resp = http.get(`${API_BASE_URL}/api/v1/lineage/search?q=LG-4200001`, {
    headers: { Authorization: `Bearer ${data.token}` },
    tags: { endpoint: 'lineage_search' },
  });
  check(resp, { 'lineage 200': (r) => r.status === 200 });
}

export function runWebhookIngress() {
  const seq = exec.scenario.iterationInTest;
  const body = JSON.stringify({
    account_number: `ACC-SOAK-${RUN_TAG}-${seq}`,
    external_id: `SAP-SOAK-${RUN_TAG}-${seq}`,
    full_name: `K6 Soak Consumer ${seq}`,
    status: 'ACTIVE',
  });
  const headers = signWebhookHeaders(body, `k6-soak-${RUN_TAG}-${seq}`);
  const resp = http.post(`${API_BASE_URL}/api/v1/ingress/${WEBHOOK_SLUG}`, body, {
    headers,
    tags: { endpoint: 'webhook_ingress' },
  });
  check(resp, { 'soak webhook 202': (r) => r.status === 202 });
}

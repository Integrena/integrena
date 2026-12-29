import http from 'k6/http';
import { check } from 'k6';
import {
  API_BASE_URL,
  SUMMARY_TREND_STATS,
  activeRates,
  fetchOperatorToken,
} from './_config.js';

const rates = activeRates();

export const options = {
  summaryTrendStats: SUMMARY_TREND_STATS,
  scenarios: {
    catalog_storm: {
      executor: 'constant-arrival-rate',
      rate: rates.catalogRate,
      timeUnit: '1s',
      duration: rates.catalogDuration,
      preAllocatedVUs: rates.catalogPreVus,
      maxVUs: rates.catalogMaxVus,
    },
  },
  thresholds: {
    // 99.9% uptime invariant across local, ci, and prod profiles
    http_req_failed: ['rate<0.001'],
    http_req_duration: [`p(95)<${rates.catalogP95Ms}`, `p(99)<${rates.catalogP99Ms}`],
    checks: ['rate>0.999'],
  },
};

export function setup() {
  return { token: fetchOperatorToken() };
}

export default function (data) {
  const resp = http.get(`${API_BASE_URL}/api/v1/workflows/catalog`, {
    headers: { Authorization: `Bearer ${data.token}` },
    tags: { endpoint: 'workflows_catalog' },
  });
  check(resp, {
    'catalog HTTP 200': (r) => r.status === 200,
    'catalog has items': (r) => r.body && r.body.includes('"items"'),
  });
}

import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';
import {
  API_BASE_URL,
  SUMMARY_TREND_STATS,
  WEBHOOK_SLUG,
  activeRates,
  signWebhookHeaders,
} from './_config.js';

const rates = activeRates();

export const options = {
  summaryTrendStats: SUMMARY_TREND_STATS,
  scenarios: {
    webhook_burst: {
      executor: 'constant-arrival-rate',
      rate: rates.webhookRate,
      timeUnit: '1s',
      duration: rates.webhookDuration,
      preAllocatedVUs: rates.webhookPreVus,
      maxVUs: rates.webhookMaxVus,
    },
  },
  thresholds: {
    // 99.9% uptime invariant across local, ci, and prod profiles
    http_req_failed: ['rate<0.001'],
    http_req_duration: [`p(95)<${rates.webhookP95Ms}`, `p(99)<${rates.webhookP99Ms}`],
    checks: ['rate>0.999'],
  },
};

const RUN_TAG = String(Date.now());

export default function () {
  const seq = exec.scenario.iterationInTest;
  const acct = `ACC-K6-${RUN_TAG}-${seq}`;
  const body = JSON.stringify({
    account_number: acct,
    external_id: `SAP-K6-${RUN_TAG}-${seq}`,
    full_name: `K6 Load Consumer ${seq}`,
    status: 'ACTIVE',
  });
  const headers = signWebhookHeaders(body, `k6-wh-${RUN_TAG}-${seq}`);
  const resp = http.post(`${API_BASE_URL}/api/v1/ingress/${WEBHOOK_SLUG}`, body, {
    headers,
    tags: { endpoint: 'webhook_ingress' },
  });
  check(resp, {
    'webhook accepted 202': (r) => r.status === 202,
  });
}

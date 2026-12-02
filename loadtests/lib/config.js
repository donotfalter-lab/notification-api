// Shared by every load test: tenants, headers, thresholds, and custom metrics.

import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { Rate, Trend } from 'k6/metrics';

export const API = __ENV.API_URL;
if (!API) throw new Error('API_URL is not set (docker compose sets it for the k6 service)');

// 429 (rate limiter) and 503 (backpressure: the tenant's queue is full, or no DB
// connection came free; both carry Retry-After) are the API protecting itself, so
// they aren't failures. Everything else (other 4xx, 5xx, timeouts) counts in
// http_req_failed. The callback can only see status codes: a 503 WITHOUT
// Retry-After fails its check in journey.js instead.
http.setResponseCallback(http.expectedStatuses(200, 202, 429, 503));

// --- custom metrics ----------------------------------------------------------------

export const rateLimited = new Rate('rate_limited'); // share of requests answered 429
export const backpressure = new Rate('backpressure'); // share of requests answered 503 with Retry-After
// Latency of requests that did real work. 429s are answered early and cheaply, so
// when many requests are limited, http_req_duration looks better than it is.
export const acceptedDuration = new Trend('accepted_duration', true);

// --- tenants -------------------------------------------------------------------------

// One read-only copy shared by all virtual users.
const tenants = new SharedArray('tenants', () => JSON.parse(open('../keys.json')));

// Share of virtual users per tenant: acme and globex 30% each, free tenants split 40%.
const FREE_SHARE = 0.4;
const PRO_WEIGHTS = { acme: 0.3, globex: 0.3 };

const freeCount = tenants.filter((t) => t.plan === 'free').length;
const weights = tenants.map((t) => PRO_WEIGHTS[t.tenant] || (t.plan === 'free' ? FREE_SHARE / freeCount : 0));

for (const t of tenants) {
  if (!t.customer_ids || t.customer_ids.length === 0) {
    throw new Error(`keys.json has no customer_ids for "${t.tenant}": run the seed again`);
  }
}

export const tenantNames = tenants.map((t) => t.tenant);

export function pickTenant() {
  let r = Math.random() * weights.reduce((a, b) => a + b, 0);
  for (let i = 0; i < tenants.length; i++) {
    r -= weights[i];
    if (r < 0) return tenants[i];
  }
  return tenants[0];
}

// --- requests --------------------------------------------------------------------------

export function headers(tenant, idempotencyKey) {
  const h = { 'Content-Type': 'application/json', 'X-API-Key': tenant.api_key };
  if (idempotencyKey) h['Idempotency-Key'] = idempotencyKey;
  return h;
}

// Unique per send, also across test runs.
export function idempotencyKey() {
  return `k6-${Date.now()}-${__VU}-${__ITER}-${Math.random().toString(36).slice(2, 10)}`;
}

export function randomInt(min, max) {
  return min + Math.floor(Math.random() * (max - min + 1));
}

export function pick(list) {
  return list[randomInt(0, list.length - 1)];
}

// --- options ---------------------------------------------------------------------------

export const ENDPOINTS = ['send', 'batch', 'status'];

// TIME_SCALE=0.1 makes every stage 10x shorter, for a quick dry run of a script.
const TIME_SCALE = Number(__ENV.TIME_SCALE || 1);

export function stage(minutes, target) {
  return { duration: `${Math.max(1, Math.round(minutes * 60 * TIME_SCALE))}s`, target };
}

function thresholds() {
  const t = {
    http_req_duration: ['p(95)<200', 'p(99)<500'],
    http_req_failed: ['rate<0.01'],
    checks: ['rate>0.99'],
  };
  // Not pass/fail criteria: k6 only prints a per-tag breakdown for metrics that have
  // a threshold, so these are always true.
  for (const e of ENDPOINTS) {
    t[`http_req_duration{endpoint:${e}}`] = ['max>=0'];
    t[`accepted_duration{endpoint:${e}}`] = ['max>=0'];
  }
  for (const name of tenantNames) {
    t[`http_req_duration{tenant:${name}}`] = ['max>=0'];
    t[`rate_limited{tenant:${name}}`] = ['rate>=0'];
  }
  return t;
}

export function buildOptions(scenario) {
  return {
    scenarios: { journey: { exec: 'default', ...scenario } },
    thresholds: thresholds(),
    summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
  };
}

// Run once before the load: a leftover backlog would skew the results.
export function warnIfQueueNotEmpty() {
  if (!__ENV.ADMIN_TOKEN) return;
  const res = http.get(`${API}/admin/queue/stats`, {
    headers: { Authorization: `Bearer ${__ENV.ADMIN_TOKEN}` },
    tags: { endpoint: 'setup' },
  });
  if (res.status !== 200) throw new Error(`GET /admin/queue/stats -> ${res.status}: is the stack up?`);
  const q = res.json();
  const waiting = q.queued + q.processing + q.delayed;
  if (waiting > 0) console.warn(`WARNING: ${waiting} jobs left from an earlier run; results may be skewed`);
  if (q.workers === 0) console.warn('WARNING: no workers registered; nothing will be delivered');
}

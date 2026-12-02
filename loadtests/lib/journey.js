// One iteration = one action by a virtual user, then think time:
//   70% send one email, 20% send a batch of 10-50, 10% check one sent earlier.

import http from 'k6/http';
import { check, sleep } from 'k6';
import {
  API, acceptedDuration, backpressure, headers, idempotencyKey, pick, pickTenant, randomInt, rateLimited,
} from './config.js';

// Per virtual user: picked once, kept for its whole life.
let tenant = null;
const sentIds = []; // notifications this user can poll
const MAX_REMEMBERED = 50;

function remember(ids) {
  sentIds.push(...ids);
  if (sentIds.length > MAX_REMEMBERED) sentIds.splice(0, sentIds.length - MAX_REMEMBERED);
}

function record(res, endpoint, okStatus) {
  const tags = { endpoint, tenant: tenant.tenant };
  const isBackpressure = res.status === 503 && !!res.headers['Retry-After'];
  rateLimited.add(res.status === 429, tags);
  backpressure.add(isBackpressure, tags);
  if (res.status === okStatus) acceptedDuration.add(res.timings.duration, tags);
  check(
    res,
    { [`${endpoint}: ${okStatus}, 429 or 503 backpressure`]: (r) => r.status === okStatus || r.status === 429 || isBackpressure },
    tags,
  );
  return res.status === okStatus;
}

function params(endpoint, name, key) {
  return {
    headers: headers(tenant, key),
    // "name" groups URLs that contain an id into one entry.
    tags: { endpoint, tenant: tenant.tenant, name },
  };
}

function email(subject) {
  return { customer_id: pick(tenant.customer_ids), subject, body: 'Load test message.' };
}

function sendOne() {
  const res = http.post(
    `${API}/v1/notifications`,
    JSON.stringify(email('Your order shipped')),
    params('send', 'POST /v1/notifications', idempotencyKey()),
  );
  if (record(res, 'send', 202)) remember([res.json('id')]);
}

function sendBatch() {
  const notifications = Array.from({ length: randomInt(10, 50) }, () => email('Weekly digest'));
  const res = http.post(
    `${API}/v1/notifications/batch`,
    JSON.stringify({ notifications }),
    params('batch', 'POST /v1/notifications/batch', idempotencyKey()),
  );
  if (record(res, 'batch', 202)) remember(res.json('items').map((i) => i.id));
}

function pollStatus() {
  const res = http.get(
    `${API}/v1/notifications/${pick(sentIds)}`,
    params('status', 'GET /v1/notifications/{id}'),
  );
  record(res, 'status', 200);
}

export function journey() {
  if (tenant === null) tenant = pickTenant();

  const r = Math.random();
  if (r < 0.7) sendOne();
  else if (r < 0.9) sendBatch();
  else if (sentIds.length > 0) pollStatus();
  else sendOne(); // nothing sent yet, so nothing to poll

  sleep(0.5 + Math.random() * 1.5);
}

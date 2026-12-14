// Worker death under steady load: one worker is stopped partway through the run.
// TARGET is the proxy, DIE_URL the worker to stop; SAFE=false sends no safe-to-fail-over header.
// FAULT=none sends load only, for a fault from experiments/faults.
//
//   k6 run -e RATE=6 -e DURATION=30s -e DIE_AT=10s experiments/k6/worker-death.js
import http from 'k6/http';
import { Counter, Rate, Trend } from 'k6/metrics';

const target = __ENV.TARGET || 'http://127.0.0.1:8080';
const dieURL = __ENV.DIE_URL || 'http://127.0.0.1:8081';
const safe = __ENV.SAFE !== 'false';

const success = new Rate('success');
const served = new Trend('served_duration', true);
const failed = new Counter('failed');

export const options = {
  scenarios: {
    load: {
      executor: 'constant-arrival-rate',
      exec: 'load',
      rate: Number(__ENV.RATE || 10),
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: 50,
    },
  },
  summaryTrendStats: ['count', 'med', 'p(99)', 'max'],
};
if (__ENV.FAULT !== 'none') {
  options.scenarios.fault = {
    executor: 'shared-iterations',
    exec: 'fault',
    iterations: 1,
    vus: 1,
    startTime: __ENV.DIE_AT || '10s',
  };
}

export function load() {
  const headers = { 'X-Wpcp-Class': 'default' };
  if (safe) {
    headers['X-Wpcp-Safe-To-Failover'] = 'true';
  }
  const res = http.post(`${target}/`, 'payload', { headers });
  success.add(res.status === 200);
  if (res.status === 200) {
    served.add(res.timings.duration);
  } else {
    failed.add(1, { reason: res.headers['X-Wpcp-Reason'] || `status_${res.status}` });
  }
}

export function fault() {
  http.post(`${dieURL}/die`);
}

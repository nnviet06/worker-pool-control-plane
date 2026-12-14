// One class, prefill, through the proxy for experiment 2a, with or without its deadline sent.
// MODE=warmup sends one at a time, MODE=closed keeps VUS in flight (4), MODE=rate offers RATE a second.
// ARM=admission sends DEADLINE and gives up 1 s after it; ARM=passthrough sends none and gives up at it.
//
//   k6 run -e POOL=fakeworker -e ARM=passthrough -e MODE=rate -e RATE=20 -e DURATION=5m \
//     -e DEADLINE=2s --out csv=run.csv experiments/k6/overload.js
import http from 'k6/http';
import { Counter } from 'k6/metrics';

const target = __ENV.TARGET || 'http://127.0.0.1:8080';
const pool = __ENV.POOL || 'fakeworker';
const arm = __ENV.ARM || 'admission';
const mode = __ENV.MODE || 'rate';
const duration = __ENV.DURATION || '5m';
const rate = Number(__ENV.RATE || 1);
const cls = 'prefill';

if (!['fakeworker', 'ollama'].includes(pool)) {
  throw new Error(`POOL=${pool}, want fakeworker or ollama`);
}
if (!['admission', 'passthrough'].includes(arm)) {
  throw new Error(`ARM=${arm}, want admission or passthrough`);
}
const template = pool === 'ollama' ? open('../../deploy/compose/calibrate/prefill.json') : '';
// The first request on an Ollama worker loads the model.
const deadline = mode === 'warmup' ? 120000 : toMs(__ENV.DEADLINE || '2s');
const sendDeadline = mode === 'warmup' || arm === 'admission';
const timeoutMs = sendDeadline ? deadline + 1000 : deadline;

const failed = new Counter('failed');

const scenarios = {
  warmup: { executor: 'per-vu-iterations', vus: 1, iterations: 6, maxDuration: '15m' },
  closed: { executor: 'constant-vus', vus: Number(__ENV.VUS || 4), duration },
  rate: {
    executor: 'constant-arrival-rate',
    rate: Math.round(rate * 3600),
    timeUnit: '1h',
    duration,
    // Every request may stay open until the client gives up, with headroom.
    preAllocatedVUs: Math.max(10, Math.ceil(rate * (timeoutMs / 1000) * 1.5)),
    maxVUs: Math.max(20, Math.ceil(rate * (timeoutMs / 1000) * 3)),
  },
};
if (!scenarios[mode]) {
  throw new Error(`MODE=${mode}, want warmup, closed or rate`);
}

export const options = {
  scenarios: { [mode]: { ...scenarios[mode], gracefulStop: `${Math.ceil(timeoutMs / 1000) + 5}s` } },
  summaryTrendStats: ['count', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const headers = { 'X-Wpcp-Class': cls };
  if (sendDeadline) {
    headers['X-Wpcp-Deadline-Ms'] = String(deadline);
    headers['X-Wpcp-Attempt-Timeout-Ms'] = String(deadline - 100);
  }
  const body = pool === 'ollama' ? template.replace('{{nonce}}', nonce()) : 'payload';
  const res = http.post(`${target}/`, body, { headers, tags: { class: cls }, timeout: `${timeoutMs}ms` });
  if (res.status !== 200) {
    failed.add(1, { class: cls, reason: res.headers['X-Wpcp-Reason'] || `status_${res.status}` });
  }
}

function nonce() {
  let s = '';
  for (let i = 0; i < 16; i++) {
    s += Math.floor(Math.random() * 16).toString(16);
  }
  return s;
}

function toMs(d) {
  const m = /^(\d+(?:\.\d+)?)(ms|s|m)$/.exec(d);
  if (!m) {
    throw new Error(`duration ${d}, want e.g. 800ms, 2s or 1m`);
  }
  return Math.round(Number(m[1]) * { ms: 1, s: 1000, m: 60000 }[m[2]]);
}

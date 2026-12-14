// Prefill and decode in turn through the proxy, for experiment 3 and experiment 1 on Ollama.
// MODE=warmup sends one at a time, MODE=closed keeps VUS in flight (4), MODE=rate offers RATE a second.
// SAFE=true marks every request safe to fail over; report with placement or recovery.
//
//   k6 run -e MODE=rate -e RATE=0.4 -e DURATION=20m -e DEADLINE_PREFILL=20s -e DEADLINE_DECODE=40s \
//     --out csv=run.csv experiments/k6/placement.js
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const target = __ENV.TARGET || 'http://127.0.0.1:8080';
const mode = __ENV.MODE || 'rate';
const duration = __ENV.DURATION || '20m';
const classes = ['prefill', 'decode'];
const templates = {
  prefill: open('../../deploy/compose/calibrate/prefill.json'),
  decode: open('../../deploy/compose/calibrate/decode.json'),
};
const deadlineMs = mode === 'warmup'
  ? { prefill: 120000, decode: 120000 } // the first request on a worker loads the model
  : { prefill: toMs(__ENV.DEADLINE_PREFILL || '20s'), decode: toMs(__ENV.DEADLINE_DECODE || '40s') };

const safe = __ENV.SAFE === 'true';
const failed = new Counter('failed');

const scenarios = {
  warmup: { executor: 'per-vu-iterations', vus: 1, iterations: 6, maxDuration: '15m' },
  closed: { executor: 'constant-vus', vus: Number(__ENV.VUS || 4), duration },
  rate: {
    executor: 'constant-arrival-rate',
    rate: Math.round(Number(__ENV.RATE || 0.4) * 3600),
    timeUnit: '1h',
    duration,
    preAllocatedVUs: 50,
  },
};
if (!scenarios[mode]) {
  throw new Error(`MODE=${mode}, want warmup, closed or rate`);
}

export const options = {
  scenarios: { [mode]: { ...scenarios[mode], gracefulStop: '120s' } }, // requests in flight finish
  summaryTrendStats: ['count', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const cls = classes[exec.scenario.iterationInTest % classes.length];
  const deadline = deadlineMs[cls];
  const headers = {
    'X-Wpcp-Class': cls,
    'X-Wpcp-Deadline-Ms': String(deadline),
    'X-Wpcp-Attempt-Timeout-Ms': String(deadline - 100),
  };
  if (safe) {
    headers['X-Wpcp-Safe-To-Failover'] = 'true';
  }
  const res = http.post(`${target}/`, templates[cls].replace('{{nonce}}', nonce()), {
    headers,
    tags: { class: cls },
    timeout: '200s', // above every deadline, so only the proxy cuts a request
  });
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
    throw new Error(`duration ${d}, want e.g. 800ms, 20s or 2m`);
  }
  return Math.round(Number(m[1]) * { ms: 1, s: 1000, m: 60000 }[m[2]]);
}

// Prefill and decode in turn through the proxy on Ollama, for experiments 1, 2b and 3.
// MODE=warmup sends one at a time, closed keeps VUS in flight (4), rate offers RATE a second.
// MODE=staged and closed-staged tag requests phase=warm in the first WARM_DURATION, then load.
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

const safe = __ENV.SAFE === 'true'; // every request safe to fail over
const failed = new Counter('failed');

const warmDuration = __ENV.WARM_DURATION || '10m';
const warmMs = toMs(warmDuration);
const scenarios = {
  warmup: { warmup: { executor: 'per-vu-iterations', vus: 1, iterations: 6, maxDuration: '15m' } },
  closed: { closed: inFlight(duration) },
  // One scenario, so the pool never holds more than VUS requests when the phase changes.
  'closed-staged': { closed: inFlight(`${warmMs + toMs(duration)}ms`) },
  rate: { rate: arrivals(__ENV.RATE || 0.4, duration) },
  staged: {
    warm: arrivals(__ENV.WARM_RATE || 0.2, warmDuration),
    load: { ...arrivals(__ENV.RATE || 0.4, duration), startTime: warmDuration },
  },
};
if (!scenarios[mode]) {
  throw new Error(`MODE=${mode}, want warmup, closed, closed-staged, rate or staged`);
}
for (const s of Object.values(scenarios[mode])) {
  s.gracefulStop = '120s'; // requests in flight finish
}

export const options = {
  scenarios: scenarios[mode],
  summaryTrendStats: ['count', 'med', 'p(95)', 'p(99)', 'max'],
};

// inFlight keeps VUS requests in flight for duration.
function inFlight(duration) {
  return { executor: 'constant-vus', vus: Number(__ENV.VUS || 4), duration };
}

// arrivals offers rate requests a second for duration; maxVUs covers a backlog up to the deadline.
function arrivals(rate, duration) {
  return {
    executor: 'constant-arrival-rate',
    rate: Math.round(Number(rate) * 3600),
    timeUnit: '1h',
    duration,
    preAllocatedVUs: 50,
    maxVUs: 150,
  };
}

export default function () {
  const cls = classes[exec.scenario.iterationInTest % classes.length];
  const phase = mode !== 'closed-staged' ? exec.scenario.name
    : exec.instance.currentTestRunDuration < warmMs ? 'warm' : 'load';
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
    tags: { class: cls, phase },
    timeout: '200s', // above every deadline, so only the proxy cuts a request
  });
  if (res.status !== 200) {
    failed.add(1, { class: cls, phase, reason: res.headers['X-Wpcp-Reason'] || `status_${res.status}` });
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

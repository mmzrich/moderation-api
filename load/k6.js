import { check } from 'k6';
import exec from 'k6/execution';
import http from 'k6/http';
import { Rate, Trend } from 'k6/metrics';

function positiveInt(name, defaultValue) {
  const value = Number(__ENV[name] || defaultValue);
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`${name} must be a positive integer`);
  }
  return value;
}

const rate = positiveInt('RATE', 80);
const duration = __ENV.DURATION || '60s';
const mode = __ENV.MODE || 'warm';
const baseURL = (__ENV.BASE_URL || 'http://127.0.0.1:8000').replace(/\/$/, '');
const firstID = positiveInt('ID_START', 1000001);
const itemCount = positiveInt('ITEM_COUNT', 10000);
const hotCount = positiveInt('HOT_COUNT', Math.min(20, itemCount));
const preAllocatedVUs = positiveInt('PREALLOCATED_VUS', Math.max(10, Math.ceil(rate / 15)));
const maxVUs = positiveInt('MAX_VUS', Math.max(preAllocatedVUs, Math.ceil(rate / 3)));

if (!['cold', 'warm'].includes(mode)) throw new Error('MODE must be cold or warm');
if (hotCount > itemCount || firstID + itemCount - 1 > 2147483647) {
  throw new Error('Invalid item ID range or HOT_COUNT');
}

const latency = new Trend('simple_predict_duration', true);
const success = new Rate('simple_predict_success');
const serverError = new Rate('simple_predict_5xx');

export const options = {
  scenarios: {
    simple_predict: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration,
      preAllocatedVUs,
      maxVUs,
    },
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(95)', 'p(99)', 'max', 'count'],
};

function predict(itemID, phase) {
  return http.post(`${baseURL}/simple_predict`, JSON.stringify({ item_id: itemID }), {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'POST /simple_predict', phase },
    timeout: '5s',
  });
}

export function setup() {
  if (mode === 'warm') {
    for (let offset = 0; offset < hotCount; offset++) {
      const response = predict(firstID + offset, 'warmup');
      if (response.status !== 200 || typeof response.json() !== 'boolean') {
        exec.test.abort(`Warmup failed for item ${firstID + offset}: HTTP ${response.status}`);
      }
    }
  }
}

export default function () {
  const iteration = exec.scenario.iterationInTest;
  if (mode === 'cold' && iteration >= itemCount) {
    exec.test.abort('Cold profile exhausted its IDs. Seed more items and increase ITEM_COUNT.');
  }
  const itemID = firstID + (mode === 'warm' ? iteration % hotCount : iteration);
  const response = predict(itemID, 'measurement');
  const ok = check(response, {
    'successful boolean prediction': (r) => r.status === 200 && typeof r.json() === 'boolean',
  });
  latency.add(response.timings.duration);
  success.add(ok);
  serverError.add(response.status >= 500 && response.status < 600);
}

export function handleSummary(data) {
  const timing = data.metrics.simple_predict_duration?.values || {};
  const successes = data.metrics.simple_predict_success?.values || {};
  const errors = data.metrics.simple_predict_5xx?.values || {};
  const result = {
    profile: { mode, rate, duration, baseURL, firstID, itemCount, hotCount, preAllocatedVUs, maxVUs },
    finishedAt: new Date().toISOString(),
    testRunDurationMs: data.state.testRunDurationMs,
    completed: timing.count || 0,
    skipped: data.metrics.dropped_iterations?.values.count || 0,
    successRate: successes.rate ?? null,
    serverErrorRate: errors.rate ?? null,
    p50: timing.med ?? null,
    p95: timing['p(95)'] ?? null,
    p99: timing['p(99)'] ?? null,
  };
  const percent = (value) => value === null ? '—' : `${(value * 100).toFixed(2)}%`;
  const ms = (value) => value === null ? '—' : `${value.toFixed(2)} ms`;
  const output = {
    stdout: [
      `${mode} cache, ${rate} req/s for ${duration}`,
      `Completed: ${result.completed}; dropped: ${result.skipped}`,
      `Success: ${percent(result.successRate)}; 5xx: ${percent(result.serverErrorRate)}`,
      `Latency p50/p95/p99: ${ms(result.p50)} / ${ms(result.p95)} / ${ms(result.p99)}`,
      '',
    ].join('\n'),
  };
  if (__ENV.SUMMARY_PATH) {
    output[__ENV.SUMMARY_PATH] = JSON.stringify({ ...result, metrics: data.metrics }, null, 2);
  }
  return output;
}

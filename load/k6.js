import http from 'k6/http'
import { Rate } from 'k6/metrics'

const rate = Number(__ENV.RATE || 50)
const available = new Rate('available')
const fast = new Rate('fast')

export const options = {
  scenarios: {
    predict: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: Math.max(30, Math.ceil(rate * 0.4)),
      maxVUs: Math.max(100, rate),
    },
  },
  thresholds: {
    available: ['rate>=0.995'],
    fast: ['rate>=0.99'],
    http_req_failed: ['rate<=0.005'],
    dropped_iterations: ['count==0'],
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
}

export default function () {
  const item_id = 1000000001 + Math.floor(Math.random() * 1000)
  const res = http.post(__ENV.BASE_URL + '/simple_predict', JSON.stringify({ item_id }), {
    headers: { 'Content-Type': 'application/json' },
    timeout: '5s',
  })
  available.add(res.status > 0 && res.status < 500)
  fast.add(res.status > 0 && res.timings.duration <= 400)
}

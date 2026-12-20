import http from 'k6/http'
import exec from 'k6/execution'
import { Rate, Trend } from 'k6/metrics'

const successful = new Trend('successful_ms', true)
const errors = new Rate('overload_errors')
const rejected = new Rate('rejected')
const rate = Number(__ENV.RATE || 1000)
const duration = 20

export const options = {
  scenarios: {
    overload: {
      executor: 'constant-arrival-rate', rate, timeUnit: '1s',
      duration: duration + 's', preAllocatedVUs: 400, maxVUs: 1200,
    },
    recovery: {
      executor: 'constant-arrival-rate', rate: 10, timeUnit: '1s',
      startTime: duration + 's', duration: '10s', preAllocatedVUs: 60,
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
}

const body = JSON.stringify({
  item_id: 1, seller_id: 1, is_verified_seller: false, images_qty: 1,
  name: 'Стол', description: 'Новый', category: 1,
})

export default function () {
  const started = Date.now() - exec.scenario.startTime
  const res = http.post(__ENV.BASE_URL + '/predict', body, {
    headers: { 'Content-Type': 'application/json' }, timeout: '5s',
  })
  if (exec.scenario.name === 'recovery') {
    console.log('probe', started, res.status, res.timings.duration)
    return
  }
  if (res.status === 200) successful.add(res.timings.duration)
  errors.add(res.status !== 200)
  rejected.add(res.status === 503 && !!res.headers['Retry-After'])
}

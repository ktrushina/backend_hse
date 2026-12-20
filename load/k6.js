import http from 'k6/http';
import { sleep } from 'k6';
import { scenario } from 'k6/execution';
import { Rate, Trend } from 'k6/metrics';

const rate = Number(__ENV.RATE || 25);
const firstItem = Number(__ENV.FIRST_ITEM_ID || 2000000000);
const items = Number(__ENV.ITEM_COUNT || 1000);
const duration = __ENV.DURATION || '1m';
const measureRecovery = __ENV.RECOVERY === '1';
const baseUrl = __ENV.BASE_URL || 'http://localhost:8000';

const serverErrors = new Rate('simple_predict_server_errors');
const slow = new Rate('simple_predict_slow');
const invalidResponse = new Rate('simple_predict_invalid_response');
const loadDuration = new Trend('load_duration_ms', true);
const successfulDuration = new Trend('successful_duration_ms', true);
const recoverySeconds = new Trend('recovery_seconds');

export const options = {
  scenarios: {
    predict: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration,
      ...(measureRecovery ? { gracefulStop: '0s' } : {}),
      preAllocatedVUs: Number(__ENV.PRE_ALLOCATED_VUS || Math.max(10, Math.ceil(rate * 0.4))),
      maxVUs: Number(__ENV.MAX_VUS || Math.max(50, Math.ceil(rate * 2))),
    },
    ...(measureRecovery ? {
      recovery: {
        executor: 'per-vu-iterations',
        exec: 'recover',
        vus: 1,
        iterations: 1,
        startTime: duration,
        maxDuration: '30s',
      },
    } : {}),
  },
  thresholds: {
    simple_predict_server_errors: ['rate<=0.005'],
    simple_predict_slow: ['rate<=0.01'],
    simple_predict_invalid_response: ['rate==0'],
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

function predict(timeout) {
  const id = firstItem + Math.floor(Math.random() * items);
  return http.post(`${baseUrl}/simple_predict?item_id=${id}`, null, {
    tags: { name: '/simple_predict' },
    timeout,
  });
}

export default function () {
  const response = predict('5s');
  loadDuration.add(response.timings.duration);
  if (response.status === 200) {
    successfulDuration.add(response.timings.duration);
  }
  serverErrors.add(response.status === 0 || response.status >= 500);
  slow.add(response.status === 0 || response.timings.duration > 350);
  invalidResponse.add(response.status >= 400 && response.status < 500);
}

export function recover() {
  let consecutive = 0;
  while (Date.now() - scenario.startTime < 28000) {
    const response = predict('750ms');
    if (response.status === 200 && response.timings.duration <= 350) {
      consecutive += 1;
      if (consecutive === 5) {
        recoverySeconds.add((Date.now() - scenario.startTime) / 1000);
        return;
      }
    } else {
      consecutive = 0;
    }
    sleep(0.2);
  }
}

export function handleSummary(data) {
  const values = (metric) => data.metrics[metric]?.values || {};
  return {
    stdout: JSON.stringify({
      requests: values('http_reqs'),
      duration_ms: values('load_duration_ms'),
      successful_duration_ms: values('successful_duration_ms'),
      server_errors: values('simple_predict_server_errors'),
      slow: values('simple_predict_slow'),
      invalid_response: values('simple_predict_invalid_response'),
      dropped: values('dropped_iterations').count || 0,
      ...(measureRecovery ? { recovery_seconds: values('recovery_seconds').avg ?? null } : {}),
    }, null, 2) + '\n',
  };
}

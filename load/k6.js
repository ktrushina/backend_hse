import http from 'k6/http';
import { Rate } from 'k6/metrics';

const rate = Number(__ENV.RATE || 25);
const firstItem = Number(__ENV.FIRST_ITEM_ID || 2000000000);
const items = Number(__ENV.ITEM_COUNT || 1000);
const baseUrl = __ENV.BASE_URL || 'http://localhost:8000';

const serverErrors = new Rate('simple_predict_server_errors');
const slow = new Rate('simple_predict_slow');
const invalidResponse = new Rate('simple_predict_invalid_response');

export const options = {
  scenarios: {
    predict: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '1m',
      preAllocatedVUs: Number(__ENV.PRE_ALLOCATED_VUS || Math.max(10, Math.ceil(rate * 0.4))),
      maxVUs: Number(__ENV.MAX_VUS || Math.max(50, Math.ceil(rate * 2))),
    },
  },
  thresholds: {
    simple_predict_server_errors: ['rate<=0.005'],
    simple_predict_slow: ['rate<=0.01'],
    simple_predict_invalid_response: ['rate==0'],
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const id = firstItem + Math.floor(Math.random() * items);
  const response = http.post(`${baseUrl}/simple_predict?item_id=${id}`, null, {
    tags: { name: '/simple_predict' },
    timeout: '5s',
  });
  serverErrors.add(response.status === 0 || response.status >= 500);
  slow.add(response.status === 0 || response.timings.duration > 350);
  invalidResponse.add(response.status >= 400 && response.status < 500);
}

export function handleSummary(data) {
  const values = (metric) => data.metrics[metric]?.values || {};
  return {
    stdout: JSON.stringify({
      requests: values('http_reqs'),
      duration_ms: values('http_req_duration'),
      server_errors: values('simple_predict_server_errors'),
      slow: values('simple_predict_slow'),
      invalid_response: values('simple_predict_invalid_response'),
      dropped: values('dropped_iterations').count || 0,
    }, null, 2) + '\n',
  };
}

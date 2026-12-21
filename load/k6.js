import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { Counter, Rate } from 'k6/metrics';

const ids = new SharedArray('item ids', () => JSON.parse(open('./item_ids.json')));
const rate = Number(__ENV.RATE || 30);
const duration = __ENV.DURATION || '1m';
const baseUrl = __ENV.BASE_URL || 'http://host.docker.internal:8000';
const runName = __ENV.RUN_NAME || 'manual';
const available = new Rate('simple_predict_available');
const fast = new Rate('simple_predict_fast');
const unexpected4xx = new Rate('simple_predict_unexpected_4xx');
const transportErrors = new Counter('transport_errors');
const serverErrors = new Counter('http_5xx');

export const options = {
    scenarios: {
        predict: {
            executor: 'constant-arrival-rate',
            rate,
            timeUnit: '1s',
            duration,
            preAllocatedVUs: Number(__ENV.PRE_ALLOCATED_VUS || Math.ceil(rate * 0.6) + 10),
            maxVUs: Number(__ENV.MAX_VUS || Math.ceil(rate * 2) + 20),
            gracefulStop: '10s',
        },
    },
    thresholds: {
        simple_predict_available: ['rate>=0.995'],
        simple_predict_fast: ['rate>=0.99'],
        simple_predict_unexpected_4xx: ['rate==0'],
        dropped_iterations: ['count==0'],
    },
    summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(95)', 'p(99)'],
    discardResponseBodies: true,
    systemTags: ['status', 'method', 'name', 'scenario', 'expected_response', 'error_code'],
};

export default function () {
    const itemId = ids[Math.floor(Math.random() * ids.length)];
    const response = http.get(`${baseUrl}/simple_predict?item_id=${itemId}`, {
        tags: { name: '/simple_predict' },
        timeout: '5s',
    });
    // Транспортная ошибка не считается успешным ответом.
    available.add(response.status > 0 && response.status < 500);
    transportErrors.add(response.status === 0 ? 1 : 0);
    serverErrors.add(response.status >= 500 ? 1 : 0);
    fast.add(response.status > 0 && response.timings.duration <= 500);
    unexpected4xx.add(response.status >= 400 && response.status < 500);
}

export function handleSummary(data) {
    const values = name => data.metrics[name] ? data.metrics[name].values : {};
    const latency = values('http_req_duration');
    const result = {
        rate,
        duration,
        actual_rps: values('http_reqs').rate,
        requests: values('http_reqs').count,
        transport_errors: values('transport_errors').count,
        http_5xx: values('http_5xx').count,
        p50_ms: latency.med,
        p95_ms: latency['p(95)'],
        p99_ms: latency['p(99)'],
        availability: values('simple_predict_available').rate,
        fast_ratio: values('simple_predict_fast').rate,
        unexpected_4xx: values('simple_predict_unexpected_4xx').rate,
        dropped: values('dropped_iterations').count || 0,
    };
    const text = JSON.stringify(result, null, 2) + '\n';
    return { stdout: text, [`/results/${runName}.json`]: text };
}

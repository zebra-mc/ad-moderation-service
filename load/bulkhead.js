import http from 'k6/http';
import exec from 'k6/execution';
import { SharedArray } from 'k6/data';
import { Counter, Rate, Trend } from 'k6/metrics';

const ids = new SharedArray('item ids', () => JSON.parse(open('./item_ids.json')));
const rate = Number(__ENV.RATE || 400);
const overloadSeconds = Number(__ENV.OVERLOAD_S || 90);
const recoverySeconds = 60;
const recoveryRate = 30;
const baseUrl = __ENV.BASE_URL || 'http://host.docker.internal:8000';
const runName = __ENV.RUN_NAME || 'bulkhead';

function phaseMetrics(name) {
    return {
        requests: new Counter(`${name}_requests`),
        successful: new Rate(`${name}_successful`),
        fast: new Rate(`${name}_fast`),
        rejected: new Counter(`${name}_rejected`),
        successLatency: new Trend(`${name}_success_duration`, true),
    };
}

const overload = phaseMetrics('overload');
const recovery = phaseMetrics('recovery');
// Отдельные 10-секундные окна, чтобы видеть восстановление после снижения RATE.
const windows = Array.from({ length: recoverySeconds / 10 }, (_, i) => ({
    requests: new Counter(`recovery_${i}_requests`),
    successful: new Rate(`recovery_${i}_successful`),
    fast: new Rate(`recovery_${i}_fast`),
}));

export const options = {
    scenarios: {
        overload: {
            executor: 'constant-arrival-rate', rate, timeUnit: '1s',
            duration: `${overloadSeconds}s`,
            preAllocatedVUs: Number(__ENV.PRE_ALLOCATED_VUS || 600),
            maxVUs: Number(__ENV.MAX_VUS || 1200), gracefulStop: '10s',
        },
        recovery: {
            executor: 'constant-arrival-rate', rate: recoveryRate, timeUnit: '1s',
            startTime: `${overloadSeconds}s`, duration: `${recoverySeconds}s`,
            preAllocatedVUs: 80, maxVUs: 200, gracefulStop: '10s',
        },
    },
    thresholds: {
        dropped_iterations: ['count==0'],
        recovery_successful: ['rate>=0.995'],
        recovery_fast: ['rate>=0.99'],
    },
    summaryTrendStats: ['med', 'p(95)', 'p(99)'],
    discardResponseBodies: true,
    systemTags: ['status', 'method', 'name', 'scenario', 'expected_response', 'error_code'],
};

export default function () {
    const isRecovery = exec.scenario.name === 'recovery';
    const phase = isRecovery ? recovery : overload;
    const bucket = isRecovery ? Math.floor((Date.now() - exec.scenario.startTime) / 10000) : -1;
    const itemId = ids[Math.floor(Math.random() * ids.length)];
    const response = http.get(`${baseUrl}/simple_predict?item_id=${itemId}`, {
        tags: { name: '/simple_predict' }, timeout: '5s',
    });
    const ok = response.status === 200;
    const fast = response.status > 0 && response.timings.duration <= 500;
    phase.requests.add(1);
    phase.successful.add(ok);
    phase.fast.add(fast);
    phase.rejected.add(response.status === 503 && response.headers['Retry-After'] ? 1 : 0);
    if (ok) {
        phase.successLatency.add(response.timings.duration);
    }
    if (isRecovery && windows[bucket]) {
        windows[bucket].requests.add(1);
        windows[bucket].successful.add(ok);
        windows[bucket].fast.add(fast);
    }
}

export function handleSummary(data) {
    const values = name => data.metrics[name] ? data.metrics[name].values : {};
    function summarize(name, seconds) {
        const requests = values(`${name}_requests`).count || 0;
        return {
            requests,
            rps: requests / seconds,
            success_ratio: values(`${name}_successful`).rate ?? null,
            fast_ratio: values(`${name}_fast`).rate ?? null,
            rejected: values(`${name}_rejected`).count || 0,
            success_p99_ms: values(`${name}_success_duration`)['p(99)'] ?? null,
        };
    }
    const result = {
        rate, overload_seconds: overloadSeconds, recovery_rate: recoveryRate,
        recovery_seconds: recoverySeconds, dropped: values('dropped_iterations').count || 0,
        overload: summarize('overload', overloadSeconds),
        recovery: summarize('recovery', recoverySeconds),
        recovery_windows: windows.map((_, i) => ({
            from_s: i * 10, to_s: (i + 1) * 10,
            requests: values(`recovery_${i}_requests`).count || 0,
            success_ratio: values(`recovery_${i}_successful`).rate ?? null,
            fast_ratio: values(`recovery_${i}_fast`).rate ?? null,
        })),
    };
    const text = JSON.stringify(result, null, 2) + '\n';
    return { stdout: text, [`/results/${runName}.json`]: text };
}

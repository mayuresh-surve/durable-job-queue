// Enqueue benchmark (JQ-36): each virtual user POSTs jobs back to back for DURATION. Run by ops/bench/enqueue.sh.
import http from 'k6/http';
import { check } from 'k6';

const url = __ENV.URL || 'http://app:8080/jobs';
const body = JSON.stringify({ type: 'echo', payload: { to: 'user@example.com', template: 'welcome', locale: 'en' } });
const params = { headers: { 'Content-Type': 'application/json' } };

export const options = {
  vus: Number(__ENV.VUS || 10),
  duration: __ENV.DURATION || '30s',
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const res = http.post(url, body, params);
  check(res, { 'status is 201': (r) => r.status === 201 });
}

export function handleSummary(data) {
  return { '/out/summary.json': JSON.stringify(data) };
}

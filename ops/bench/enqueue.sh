#!/usr/bin/env bash
# Enqueue benchmark (JQ-36): how many jobs per second POST /jobs accepts, at several levels of concurrency.
#
#   ops/bench/enqueue.sh                          # 1, 10, 50, 100 and 200 concurrent clients, 30 s each
#   VUS_STEPS="10 100" DURATION_SECONDS=60 ops/bench/enqueue.sh
#
# Runs in its own Compose project (jobqueue-bench) with workers off, so only enqueue is measured.
# The load tool is k6 in Docker, on the stack's network, so it needs nothing installed. Each step's
# rows in the database are counted and compared with k6's count of 201 responses.
# Caveat: k6, the app and Postgres share this machine's CPUs.
set -euo pipefail

VUS_STEPS=${VUS_STEPS:-"1 10 50 100 200"}
DURATION_SECONDS=${DURATION_SECONDS:-30}
WARMUP_SECONDS=${WARMUP_SECONDS:-15}  # not reported: lets the JVM compile the hot path first
KEEP=${KEEP:-0}
K6_IMAGE=grafana/k6:2.4.0

cd "$(dirname "$0")/../.."
export COMPOSE_PROJECT_NAME=jobqueue-bench JOBQUEUE_WORKER_ENABLED=false
export APP_PORT=${BENCH_APP_PORT:-28080} PG_PORT=${BENCH_PG_PORT:-25432}

compose() { docker compose "$@"; }
sql() { compose exec -T postgres psql -U jobqueue -d jobqueue -v ON_ERROR_STOP=1 -tAc "$1"; }
log() { echo "$(date +%H:%M:%S)  $*" >&2; }
source ops/env.sh
now() { python3 -c 'import time; print(f"{time.time():.2f}")'; }

out=$(mktemp -d)
teardown() {
  docker rm -f jobqueue-bench-k6 >/dev/null 2>&1 || true
  rm -rf "$out"
  if [[ "$KEEP" != 1 ]]; then compose down -v >/dev/null 2>&1 || true; fi
}
trap teardown EXIT

log "fresh bench stack (project $COMPOSE_PROJECT_NAME, workers off)"
compose down -v >/dev/null 2>&1 || true
compose up -d --build postgres app >/dev/null 2>&1
for _ in $(seq 1 90); do curl -sf "localhost:$APP_PORT/actuator/health" >/dev/null && break; sleep 1; done
curl -sf "localhost:$APP_PORT/actuator/health" >/dev/null || { log "app did not become healthy"; exit 1; }

k6() { # $1 = virtual users, $2 = seconds
  local k6_started; k6_started=$(now)
  docker run --rm --name jobqueue-bench-k6 --network "${COMPOSE_PROJECT_NAME}_default" \
    -e VUS="$1" -e DURATION="$2s" -v "$PWD/ops/bench:/scripts:ro" -v "$out:/out" \
    "$K6_IMAGE" run --quiet /scripts/enqueue.js >/dev/null
  python3 -c "print(f'{$(now) - $k6_started:.1f}')" > "$out/host_seconds"
}

log "warm-up: 10 clients for ${WARMUP_SECONDS}s (not reported)"
k6 10 "$WARMUP_SECONDS"

print_env "1 app instance, workers off, $(docker run --rm "$K6_IMAGE" version | head -1 | cut -d' ' -f1-2), ${DURATION_SECONDS} s per step after a ${WARMUP_SECONDS} s warm-up"
printf '%8s %10s %10s %9s %9s %9s %9s %7s   %s\n' clients requests "rows" "jobs/s" "p50 ms" "p95 ms" "p99 ms" "errors" "CPU at midpoint (app / postgres / k6)"
invalid=0
for vus in $VUS_STEPS; do
  before=$(sql "SELECT count(*) FROM jobs")
  ( sleep $(( DURATION_SECONDS / 2 ))
    docker stats --no-stream --format '{{.Name}} {{.CPUPerc}}' jobqueue-bench-app-1 jobqueue-bench-postgres-1 jobqueue-bench-k6 \
      | awk '{ printf "%s ", $2 }' > "$out/cpu" ) &
  sampler=$!
  : > "$out/cpu"
  k6 "$vus" "$DURATION_SECONDS"
  # docker stats can hang if a container exits while it reads, so never wait on it past the step.
  kill "$sampler" 2>/dev/null || true; pkill -f 'docker stats --no-stream --format {{.Name}}' 2>/dev/null || true
  wait "$sampler" 2>/dev/null || true
  rows=$(( $(sql "SELECT count(*) FROM jobs") - before ))
  python3 - "$out/summary.json" "$vus" "$rows" "$(cat "$out/host_seconds")" "$(cat "$out/cpu")" <<'PY' || invalid=1
import json, sys
summary, vus, rows, host_seconds, cpu = sys.argv[1], sys.argv[2], int(sys.argv[3]), float(sys.argv[4]), sys.argv[5]
data = json.load(open(summary))
m = data['metrics']
seconds = data['state']['testRunDurationMs'] / 1000  # k6's own measure of the run, not the requested duration
d = m['http_req_duration']['values']
reqs = int(m['http_reqs']['values']['count'])
ok = int(m['checks']['values']['passes'])
print(f"{vus:>8} {reqs:>10} {rows:>10} {rows / seconds:>9.0f} {d['med']:>9.1f} {d['p(95)']:>9.1f} {d['p(99)']:>9.1f} {reqs - ok:>7}   {cpu.strip().replace(' ', ' / ')}")
if ok != rows:
    sys.exit(f"INVALID: k6 saw {ok} responses of 201 but the database has {rows} new rows")
# The host's wall time includes about a second of container start and stop. If k6's clock disagrees by more than
# that, the Docker VM's clock jumped (seen after the Mac slept) and none of this step's timings can be trusted.
if abs(host_seconds - seconds) > 2:
    sys.exit(f"INVALID: k6 measured {seconds:.1f} s but the run took {host_seconds:.1f} s on the host's clock")
PY
done
if (( invalid )); then log "some steps are INVALID; restart Docker and run again"; exit 1; fi

#!/usr/bin/env bash
# Claim benchmark (JQ-37): how many jobs per second one app instance claims and completes, by worker count,
# and how long a claim takes (p50 / p99).
#
#   ops/bench/claim.sh                                   # 1, 5, 10, 25, 50 and 100 workers, 20 s each
#   WORKER_STEPS="10 50" WINDOW_SECONDS=30 ops/bench/claim.sh
#
# Own Compose project (jobqueue-bench). It inserts one large backlog of echo jobs, then for each worker count
# restarts the app with that many worker threads, waits WARMUP_SECONDS, and counts the jobs completed in the
# next WINDOW_SECONDS by the host's clock. Claim latency is the claim call as the worker sees it (waiting for a
# pooled connection plus the query), read from the app's jobqueue_claim_query_seconds histogram before and
# after the window. Keep the machine awake while it runs (caffeinate -is on a Mac).
set -euo pipefail

WORKER_STEPS=${WORKER_STEPS:-"1 5 10 25 50 100"}
BACKLOG=${BACKLOG:-2000000}
WARMUP_SECONDS=${WARMUP_SECONDS:-5}
WINDOW_SECONDS=${WINDOW_SECONDS:-20}
KEEP=${KEEP:-0}

cd "$(dirname "$0")/../.."
export COMPOSE_PROJECT_NAME=jobqueue-bench APP_PORT=${BENCH_APP_PORT:-28080} PG_PORT=${BENCH_PG_PORT:-25432}

compose() { docker compose "$@"; }
sql() { compose exec -T postgres psql -U jobqueue -d jobqueue -v ON_ERROR_STOP=1 -tAc "$1"; }
log() { echo "$(date +%H:%M:%S)  $*" >&2; }
now() { python3 -c 'import time; print(f"{time.time():.2f}")'; }
metrics() { curl -sf "localhost:$APP_PORT/actuator/prometheus" | grep '^jobqueue_claim_query_seconds_bucket' | grep 'result="claimed"'; }

out=$(mktemp -d)
teardown() { rm -rf "$out"; if [[ "$KEEP" != 1 ]]; then compose down -v >/dev/null 2>&1 || true; fi; }
trap teardown EXIT

log "fresh bench stack (project $COMPOSE_PROJECT_NAME); inserting $BACKLOG echo jobs with workers off"
compose down -v >/dev/null 2>&1 || true
JOBQUEUE_WORKER_ENABLED=false compose up -d --build postgres app >/dev/null 2>&1
for _ in $(seq 1 60); do sql "SELECT 1" >/dev/null 2>&1 && break; sleep 1; done
for _ in $(seq 1 90); do curl -sf "localhost:$APP_PORT/actuator/health" >/dev/null && break; sleep 1; done # Flyway has created the tables
sql "INSERT INTO jobs (type, payload) SELECT 'echo', jsonb_build_object('n', n) FROM generate_series(1, $BACKLOG) AS n" >/dev/null
sql "VACUUM ANALYZE jobs" >/dev/null # its own statement: VACUUM can't run inside a transaction

log "$(sysctl -n machdep.cpu.brand_string 2>/dev/null || uname -m), $(docker info --format '{{.NCPU}} CPUs for Docker'); 1 app instance, pool of 10 connections"
printf '%8s %10s %9s %12s %12s   %s\n' workers completed "jobs/s" "claim p50" "claim p99" "CPU at midpoint (app / postgres)"
for workers in $WORKER_STEPS; do
  JOBQUEUE_WORKER_ENABLED=true JOBQUEUE_WORKER_THREADS=$workers compose up -d app >/dev/null 2>&1
  for _ in $(seq 1 90); do curl -sf "localhost:$APP_PORT/actuator/health" >/dev/null && break; sleep 1; done
  sleep "$WARMUP_SECONDS"

  metrics > "$out/before"; c0=$(sql "SELECT count(*) FROM jobs WHERE status = 'completed'"); t0=$(now)
  sleep $(( WINDOW_SECONDS / 2 ))
  cpu=$(docker stats --no-stream --format '{{.CPUPerc}}' jobqueue-bench-app-1 jobqueue-bench-postgres-1 | paste -sd/ - | sed 's#/# / #')
  sleep $(( WINDOW_SECONDS - WINDOW_SECONDS / 2 ))
  metrics > "$out/after"; c1=$(sql "SELECT count(*) FROM jobs WHERE status = 'completed'"); t1=$(now)
  left=$(sql "SELECT count(*) FROM jobs WHERE status = 'queued'")
  (( left > 0 )) || { log "INVALID: the backlog ran out during the window; raise BACKLOG"; exit 1; }

  python3 - "$out/before" "$out/after" "$workers" "$c0" "$c1" "$t0" "$t1" "$cpu" <<'PY'
import re, sys
before, after, workers, c0, c1, t0, t1, cpu = sys.argv[1:]

def buckets(path):  # cumulative count per upper bound, summed over job types
    total = {}
    for line in open(path):
        le = re.search(r'le="([^"]+)"', line)[1]
        total[float(le)] = total.get(float(le), 0) + float(line.split()[-1])
    return total

b, a = buckets(before), buckets(after)
window = sorted((le, a[le] - b.get(le, 0)) for le in a)  # claims made during the window

def quantile(q):  # linear interpolation inside the bucket, as Prometheus' histogram_quantile does
    rank = q * window[-1][1]
    lower_le, lower_count = 0.0, 0.0
    for le, count in window:
        if count >= rank:
            if le == float('inf'):
                return lower_le
            return lower_le + (le - lower_le) * (rank - lower_count) / max(count - lower_count, 1e-9)
        lower_le, lower_count = le, count

done = int(c1) - int(c0)
seconds = float(t1) - float(t0)
print(f"{workers:>8} {done:>10} {done / seconds:>9.0f} {quantile(0.5) * 1000:>9.1f} ms {quantile(0.99) * 1000:>9.1f} ms   {cpu}")
PY
  compose stop app >/dev/null 2>&1
done

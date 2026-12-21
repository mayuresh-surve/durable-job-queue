#!/usr/bin/env bash
# Chaos harness (JQ-31): enqueue N "chaos" jobs, let the workers drain them, report what happened.
#
#   ops/chaos/run.sh                 # 100,000 jobs
#   ops/chaos/run.sh 5000            # fewer jobs
#   KEEP=1 ops/chaos/run.sh          # leave the chaos stack running afterwards (for inspection)
#
# Runs in its own Compose project (jobqueue-chaos) with its own volume and ports, so it never touches
# the dev stack's data. Each run starts from an empty database. Exits non-zero only if the run itself
# fails (stack does not start, jobs do not drain in time); judging the counts is JQ-34's assertion.
set -euo pipefail

JOBS=${1:-100000}
WORK_MILLIS=${WORK_MILLIS:-0}            # per-job work before the effect (ChaosHandler payload.workMillis)
TIMEOUT_SECONDS=${TIMEOUT_SECONDS:-1800} # give up if jobs have not drained by then
KEEP=${KEEP:-0}

cd "$(dirname "$0")/../.."
export COMPOSE_PROJECT_NAME=jobqueue-chaos
export APP_PORT=${CHAOS_APP_PORT:-18080} PG_PORT=${CHAOS_PG_PORT:-15432}

compose() { docker compose "$@"; }
sql() { compose exec -T postgres psql -U jobqueue -d jobqueue -v ON_ERROR_STOP=1 -tAc "$1"; }
log() { echo "$(date +%H:%M:%S)  $*"; }

teardown() { if [[ "$KEEP" != 1 ]]; then compose down -v >/dev/null 2>&1 || true; fi; }
trap teardown EXIT

log "fresh chaos stack (project $COMPOSE_PROJECT_NAME, app :$APP_PORT, postgres :$PG_PORT)"
compose down -v >/dev/null 2>&1 || true
compose up -d --build postgres app >/dev/null 2>&1
for _ in $(seq 1 90); do
  curl -sf "localhost:$APP_PORT/actuator/health" >/dev/null && break
  sleep 1
done
curl -sf "localhost:$APP_PORT/actuator/health" >/dev/null || { log "app did not become healthy"; compose logs app | tail -30; exit 1; }

log "enqueueing $JOBS chaos jobs (workMillis=$WORK_MILLIS)"
# Straight into the table: the harness tests processing, not the HTTP API (JQ-36 benchmarks enqueue).
sql "INSERT INTO jobs (type, payload) SELECT 'chaos', jsonb_build_object('workMillis', $WORK_MILLIS, 'n', n)
     FROM generate_series(1, $JOBS) AS n; NOTIFY jobs;" >/dev/null
started=$(date +%s)

while :; do
  read -r queued running completed dead <<<"$(sql "SELECT
      count(*) FILTER (WHERE status = 'queued'), count(*) FILTER (WHERE status = 'running'),
      count(*) FILTER (WHERE status = 'completed'), count(*) FILTER (WHERE status = 'dead')
      FROM jobs WHERE type = 'chaos'" | tr '|' ' ')"
  log "queued $queued  running $running  completed $completed  dead $dead"
  (( queued + running == 0 )) && break
  if (( $(date +%s) - started > TIMEOUT_SECONDS )); then log "not drained after ${TIMEOUT_SECONDS}s"; exit 1; fi
  sleep 5
done
elapsed=$(( $(date +%s) - started ))

log "report"
sql "WITH per_job AS (
       SELECT j.id, j.status, j.attempts, count(e.id) AS effects
       FROM jobs j LEFT JOIN chaos_effects e ON e.job_id = j.id
       WHERE j.type = 'chaos'
       GROUP BY j.id, j.status, j.attempts)
     SELECT
       count(*)                                                      AS enqueued,
       count(*) FILTER (WHERE status = 'completed')                  AS completed,
       count(*) FILTER (WHERE status = 'dead')                       AS dead,
       count(*) FILTER (WHERE status NOT IN ('completed', 'dead'))   AS unfinished,
       sum(effects)                                                  AS effect_rows,
       count(*) FILTER (WHERE effects = 1)                           AS jobs_with_one_effect,
       count(*) FILTER (WHERE effects = 0)                           AS jobs_with_no_effect,
       count(*) FILTER (WHERE effects > 1)                           AS jobs_with_duplicate_effects,
       count(*) FILTER (WHERE attempts > 1)                          AS jobs_run_more_than_once,
       sum(attempts)                                                 AS total_attempts
     FROM per_job" \
  | awk -F'|' -v elapsed="$elapsed" '{
      printf "  %-30s %s\n", "enqueued", $1
      printf "  %-30s %s\n", "completed", $2
      printf "  %-30s %s\n", "dead", $3
      printf "  %-30s %s\n", "unfinished", $4
      printf "  %-30s %s\n", "effect rows", $5
      printf "  %-30s %s\n", "jobs with exactly 1 effect", $6
      printf "  %-30s %s\n", "jobs with no effect (lost)", $7
      printf "  %-30s %s\n", "jobs with >1 effect (dup)", $8
      printf "  %-30s %s\n", "jobs run more than once", $9
      printf "  %-30s %s\n", "total attempts", $10
      printf "  %-30s %s s (%.0f jobs/s)\n", "drain time", elapsed, (elapsed > 0 ? $1 / elapsed : $1)
    }'
